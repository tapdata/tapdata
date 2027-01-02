package com.tapdata.tm.it.harness;

import com.tapdata.tm.sso.dto.SamlConfig;
import com.tapdata.tm.sso.dto.SpKeyPair;
import com.tapdata.tm.sso.security.OpenSamlBootstrap;
import com.tapdata.tm.sso.security.SamlPemUtil;
import com.tapdata.tm.sso.security.SpKeyPairGenerator;
import org.opensaml.core.xml.XMLObject;
import org.opensaml.core.xml.io.Marshaller;
import org.opensaml.core.xml.schema.XSString;
import org.opensaml.core.xml.schema.impl.XSStringBuilder;
import org.opensaml.saml.saml2.core.Assertion;
import org.opensaml.saml.saml2.core.Attribute;
import org.opensaml.saml.saml2.core.AttributeStatement;
import org.opensaml.saml.saml2.core.AttributeValue;
import org.opensaml.saml.saml2.core.Audience;
import org.opensaml.saml.saml2.core.AudienceRestriction;
import org.opensaml.saml.saml2.core.AuthnContext;
import org.opensaml.saml.saml2.core.AuthnContextClassRef;
import org.opensaml.saml.saml2.core.AuthnRequest;
import org.opensaml.saml.saml2.core.AuthnStatement;
import org.opensaml.saml.saml2.core.Conditions;
import org.opensaml.saml.saml2.core.EncryptedAssertion;
import org.opensaml.saml.saml2.core.Issuer;
import org.opensaml.saml.saml2.core.LogoutRequest;
import org.opensaml.saml.saml2.core.NameID;
import org.opensaml.saml.saml2.core.Response;
import org.opensaml.saml.saml2.core.SessionIndex;
import org.opensaml.saml.saml2.core.Status;
import org.opensaml.saml.saml2.core.StatusCode;
import org.opensaml.saml.saml2.core.Subject;
import org.opensaml.saml.saml2.core.SubjectConfirmation;
import org.opensaml.saml.saml2.core.SubjectConfirmationData;
import org.opensaml.saml.saml2.encryption.Encrypter;
import org.opensaml.security.x509.BasicX509Credential;
import org.opensaml.xmlsec.encryption.support.DataEncryptionParameters;
import org.opensaml.xmlsec.encryption.support.EncryptionConstants;
import org.opensaml.xmlsec.encryption.support.KeyEncryptionParameters;
import org.opensaml.xmlsec.signature.Signature;
import org.opensaml.xmlsec.signature.support.SignatureConstants;
import org.opensaml.xmlsec.signature.support.Signer;
import org.w3c.dom.Element;

import javax.xml.namespace.QName;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import java.io.ByteArrayOutputStream;
import java.io.StringWriter;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;

/**
 * 进程内 SAML 2.0 虚拟 IdP 固件（包 5 · {@code C-06 / TM-06}）。
 * <p>
 * 复用生产 {@link SpKeyPairGenerator} 与 {@link OpenSamlBootstrap} 在内存生成自签 IdP X.509 密钥对，
 * 一键产出合法签名、指定 {@code AssertionId} 重放、过期、异钥篡改签名与 XXE 攻击等真实 Base64 XML {@code SAMLResponse}，
 * 供 {@code SamlResponseValidatorImpl} + 真实 MongoDB {@code SamlReplayCacheServiceImpl} 端到端集成测试使用。
 */
public final class SamlIdpTestFixture {

    private final String spEntityId;
    private final String acsUrl;
    private final String idpEntityId;
    private final SpKeyPair idpKeyPair;

    private SamlIdpTestFixture(String spEntityId, String acsUrl, String idpEntityId, SpKeyPair idpKeyPair) {
        this.spEntityId = spEntityId;
        this.acsUrl = acsUrl;
        this.idpEntityId = idpEntityId;
        this.idpKeyPair = idpKeyPair;
    }

    public static SamlIdpTestFixture create() {
        return create("https://tapdata.it/sp", "https://tapdata.it/api/sso/saml/acs", "https://idp.tapdata.it/entity");
    }

    public static SamlIdpTestFixture create(String spEntityId, String acsUrl, String idpEntityId) {
        SpKeyPair keyPair = new SpKeyPairGenerator().generate("CN=TapData IT IdP");
        return new SamlIdpTestFixture(spEntityId, acsUrl, idpEntityId, keyPair);
    }

    public String spEntityId() {
        return spEntityId;
    }

    public String acsUrl() {
        return acsUrl;
    }

    public String idpEntityId() {
        return idpEntityId;
    }

    public String idpCertificatePem() {
        return idpKeyPair.getCertificatePem();
    }

    /** 构造与本虚拟 IdP 匹配的 {@link SamlConfig}（开启强制断言验签）。 */
    public SamlConfig buildSamlConfig() {
        return SamlConfig.builder()
                .enabled(true)
                .spEntityId(spEntityId)
                .spAcsUrl(acsUrl)
                .idpEntityId(idpEntityId)
                .idpSigningCertificate(idpKeyPair.getCertificatePem())
                .wantAssertionsSigned(true)
                .clockSkewSeconds(120)
                .build();
    }

    /** 签发一条合法有效的 Base64 编码 {@code SAMLResponse}（默认有效期 5 分钟）。 */
    public String issueValidResponseBase64(String nameId, String inResponseTo) throws Exception {
        return issueResponseBase64(nameId, inResponseTo, "_assert-" + UUID.randomUUID(), Instant.now().plusSeconds(300), idpKeyPair);
    }

    /** 签发一条指定 {@code assertionId} 与截止时间的 {@code SAMLResponse}（用于验证 MongoDB 重放缓存与过期边界）。 */
    public String issueResponseBase64(String nameId, String inResponseTo, String assertionId, Instant notOnOrAfter) throws Exception {
        return issueResponseBase64(nameId, inResponseTo, assertionId, notOnOrAfter, idpKeyPair);
    }

    /** 签发一条已过期（10 分钟前失效）的 {@code SAMLResponse}。 */
    public String issueExpiredResponseBase64(String nameId, String inResponseTo) throws Exception {
        return issueResponseBase64(nameId, inResponseTo, "_expired-" + UUID.randomUUID(), Instant.now().minusSeconds(600), idpKeyPair);
    }

    /** 使用另一把未知私钥签发 {@code SAMLResponse}（模拟签名伪造/证书不匹配）。 */
    public String issueUntrustedSignerResponseBase64(String nameId, String inResponseTo) throws Exception {
        SpKeyPair forged = new SpKeyPairGenerator().generate("CN=Untrusted Attacker IdP");
        return issueResponseBase64(nameId, inResponseTo, "_forged-" + UUID.randomUUID(), Instant.now().plusSeconds(300), forged);
    }

    /** 签发合法断言后篡改 XML 中的 NameID 内容（破坏 XML-DSig 摘要）。 */
    public String issueTamperedBodyResponseBase64(String originalNameId, String tamperedNameId, String inResponseTo) throws Exception {
        String validB64 = issueValidResponseBase64(originalNameId, inResponseTo);
        String xml = new String(Base64.getDecoder().decode(validB64), StandardCharsets.UTF_8);
        String tampered = xml.replace(originalNameId, tamperedNameId);
        return Base64.getEncoder().encodeToString(tampered.getBytes(StandardCharsets.UTF_8));
    }

    /** 构造携带外部实体声明（XXE）的恶意 SAML 载荷。 */
    public String issueXxePayloadBase64() {
        String xxe = "<?xml version=\"1.0\"?>"
                + "<!DOCTYPE Response [ <!ENTITY xxe SYSTEM \"file:///etc/passwd\"> ]>"
                + "<samlp:Response xmlns:samlp=\"urn:oasis:names:tc:SAML:2.0:protocol\">&xxe;</samlp:Response>";
        return Base64.getEncoder().encodeToString(xxe.getBytes(StandardCharsets.UTF_8));
    }

    /** 签发携带自定义属性与 {@code SessionNotOnOrAfter} 的合法签名 {@code SAMLResponse}。 */
    public String issueResponseWithAttributesBase64(
            String nameId,
            String inResponseTo,
            String assertionId,
            String sessionIndex,
            Instant notOnOrAfter,
            Instant sessionNotOnOrAfter,
            Map<String, List<String>> attributes) throws Exception {
        Assertion assertion = buildAssertion(
                nameId, inResponseTo, assertionId, sessionIndex, notOnOrAfter, sessionNotOnOrAfter,
                idpEntityId, acsUrl, SubjectConfirmation.METHOD_BEARER, attributes);
        signAssertion(assertion, idpKeyPair.getCertificatePem(), idpKeyPair.getPrivateKeyPem());
        Response response = buildResponseEnvelope(inResponseTo, idpEntityId);
        response.getAssertions().add(assertion);
        return Base64.getEncoder().encodeToString(marshall(response).getBytes(StandardCharsets.UTF_8));
    }

    /** 签发使用 SP X.509 公钥加密的 {@code EncryptedAssertion} {@code SAMLResponse}（内部断言仍由 IdP 签名）。 */
    public String issueEncryptedAssertionResponseBase64(
            String nameId,
            String inResponseTo,
            String assertionId,
            String spCertificatePem) throws Exception {
        OpenSamlBootstrap.ensureInitialized();
        Assertion assertion = buildAssertion(
                nameId, inResponseTo, assertionId, "it-enc-session-" + UUID.randomUUID(),
                Instant.now().plusSeconds(300), null,
                idpEntityId, acsUrl, SubjectConfirmation.METHOD_BEARER, null);
        signAssertion(assertion, idpKeyPair.getCertificatePem(), idpKeyPair.getPrivateKeyPem());

        X509Certificate spCert = SamlPemUtil.parseCertificate(spCertificatePem);
        BasicX509Credential spCredential = new BasicX509Credential(spCert);

        DataEncryptionParameters dataParams = new DataEncryptionParameters();
        dataParams.setAlgorithm(EncryptionConstants.ALGO_ID_BLOCKCIPHER_AES128_GCM);

        KeyEncryptionParameters kekParams = new KeyEncryptionParameters();
        kekParams.setEncryptionCredential(spCredential);
        kekParams.setAlgorithm(EncryptionConstants.ALGO_ID_KEYTRANSPORT_RSAOAEP);

        Encrypter encrypter = new Encrypter(dataParams, kekParams);
        encrypter.setKeyPlacement(Encrypter.KeyPlacement.INLINE);
        EncryptedAssertion encryptedAssertion = encrypter.encrypt(assertion);

        Response response = buildResponseEnvelope(inResponseTo, idpEntityId);
        response.getEncryptedAssertions().add(encryptedAssertion);
        return Base64.getEncoder().encodeToString(marshall(response).getBytes(StandardCharsets.UTF_8));
    }

    /** 签发缺失或伪造 {@code Issuer} 的 {@code SAMLResponse}（用于锁定 DEF-2）。 */
    public String issueResponseWithCustomIssuerBase64(
            String nameId,
            String inResponseTo,
            String assertionId,
            String responseIssuerValue,
            String assertionIssuerValue) throws Exception {
        Assertion assertion = buildAssertion(
                nameId, inResponseTo, assertionId, "it-session-" + UUID.randomUUID(),
                Instant.now().plusSeconds(300), null,
                assertionIssuerValue, acsUrl, SubjectConfirmation.METHOD_BEARER, null);
        signAssertion(assertion, idpKeyPair.getCertificatePem(), idpKeyPair.getPrivateKeyPem());
        Response response = buildResponseEnvelope(inResponseTo, responseIssuerValue);
        response.getAssertions().add(assertion);
        return Base64.getEncoder().encodeToString(marshall(response).getBytes(StandardCharsets.UTF_8));
    }

    /** 签发 {@code SubjectConfirmationData/@Recipient} 为空（null/空白）的 {@code SAMLResponse}（用于锁定 DEF-2）。 */
    public String issueResponseWithBlankRecipientBase64(
            String nameId,
            String inResponseTo,
            String assertionId) throws Exception {
        Assertion assertion = buildAssertion(
                nameId, inResponseTo, assertionId, "it-session-" + UUID.randomUUID(),
                Instant.now().plusSeconds(300), null,
                idpEntityId, null, SubjectConfirmation.METHOD_BEARER, null);
        signAssertion(assertion, idpKeyPair.getCertificatePem(), idpKeyPair.getPrivateKeyPem());
        Response response = buildResponseEnvelope(inResponseTo, idpEntityId);
        response.getAssertions().add(assertion);
        return Base64.getEncoder().encodeToString(marshall(response).getBytes(StandardCharsets.UTF_8));
    }

    /** 签发非 Bearer（如 {@code holder-of-key}）{@code SubjectConfirmation/@Method} 的 {@code SAMLResponse}（用于锁定 DEF-2）。 */
    public String issueResponseWithConfirmationMethodBase64(
            String nameId,
            String inResponseTo,
            String assertionId,
            String confirmationMethod) throws Exception {
        Assertion assertion = buildAssertion(
                nameId, inResponseTo, assertionId, "it-session-" + UUID.randomUUID(),
                Instant.now().plusSeconds(300), null,
                idpEntityId, acsUrl, confirmationMethod, null);
        signAssertion(assertion, idpKeyPair.getCertificatePem(), idpKeyPair.getPrivateKeyPem());
        Response response = buildResponseEnvelope(inResponseTo, idpEntityId);
        response.getAssertions().add(assertion);
        return Base64.getEncoder().encodeToString(marshall(response).getBytes(StandardCharsets.UTF_8));
    }

    /** 构造已按 HTTP-Redirect 规范签名的 IdP {@code LogoutRequest} 查询串（不含前导 {@code ?}）。 */
    public String buildSignedLogoutRequestQuery(
            String requestId,
            String nameId,
            String sessionIndex,
            String relayState,
            String sigAlgUri) throws Exception {
        return buildSignedLogoutRequestQuery(requestId, nameId, sessionIndex, relayState, sigAlgUri, idpKeyPair);
    }

    /** 使用指定密钥对构造已签名的 HTTP-Redirect {@code LogoutRequest} 查询串。 */
    public String buildSignedLogoutRequestQuery(
            String requestId,
            String nameId,
            String sessionIndex,
            String relayState,
            String sigAlgUri,
            SpKeyPair signingKeyPair) throws Exception {
        OpenSamlBootstrap.ensureInitialized();
        LogoutRequest logoutRequest = buildObject(LogoutRequest.DEFAULT_ELEMENT_NAME);
        logoutRequest.setID(requestId);
        logoutRequest.setIssueInstant(Instant.now());
        Issuer issuer = buildObject(Issuer.DEFAULT_ELEMENT_NAME);
        issuer.setValue(idpEntityId);
        logoutRequest.setIssuer(issuer);

        NameID name = buildObject(NameID.DEFAULT_ELEMENT_NAME);
        name.setValue(nameId);
        name.setFormat("urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress");
        logoutRequest.setNameID(name);

        if (sessionIndex != null && !sessionIndex.isBlank()) {
            SessionIndex idx = buildObject(SessionIndex.DEFAULT_ELEMENT_NAME);
            idx.setValue(sessionIndex);
            logoutRequest.getSessionIndexes().add(idx);
        }

        String deflatedB64 = deflateAndBase64(marshallXml(logoutRequest));
        String effectiveSigAlg = sigAlgUri != null
                ? sigAlgUri : "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256";
        String jcaAlg = effectiveSigAlg.contains("sha1") ? "SHA1withRSA" : "SHA256withRSA";

        StringBuilder query = new StringBuilder();
        query.append("SAMLRequest=").append(URLEncoder.encode(deflatedB64, StandardCharsets.UTF_8));
        if (relayState != null && !relayState.isBlank()) {
            query.append("&RelayState=").append(URLEncoder.encode(relayState, StandardCharsets.UTF_8));
        }
        query.append("&SigAlg=").append(URLEncoder.encode(effectiveSigAlg, StandardCharsets.UTF_8));

        PrivateKey privateKey = SamlPemUtil.parsePrivateKey(signingKeyPair.getPrivateKeyPem());
        java.security.Signature signer = java.security.Signature.getInstance(jcaAlg);
        signer.initSign(privateKey);
        signer.update(query.toString().getBytes(StandardCharsets.UTF_8));
        String sigB64 = Base64.getEncoder().encodeToString(signer.sign());
        query.append("&Signature=").append(URLEncoder.encode(sigB64, StandardCharsets.UTF_8));
        return query.toString();
    }

    /** 构造携带非 {@code LogoutRequest} 合法 SAML XML（{@code AuthnRequest}）的 HTTP-Redirect 查询串（用于锁定 DEF-3）。 */
    public String buildNonLogoutRequestSloQuery(String requestId) throws Exception {
        OpenSamlBootstrap.ensureInitialized();
        AuthnRequest authnRequest = buildObject(AuthnRequest.DEFAULT_ELEMENT_NAME);
        authnRequest.setID(requestId);
        authnRequest.setIssueInstant(Instant.now());
        Issuer issuer = buildObject(Issuer.DEFAULT_ELEMENT_NAME);
        issuer.setValue(idpEntityId);
        authnRequest.setIssuer(issuer);

        String deflatedB64 = deflateAndBase64(marshallXml(authnRequest));
        String sigAlg = "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256";
        StringBuilder query = new StringBuilder();
        query.append("SAMLRequest=").append(URLEncoder.encode(deflatedB64, StandardCharsets.UTF_8));
        query.append("&SigAlg=").append(URLEncoder.encode(sigAlg, StandardCharsets.UTF_8));

        PrivateKey privateKey = SamlPemUtil.parsePrivateKey(idpKeyPair.getPrivateKeyPem());
        java.security.Signature signer = java.security.Signature.getInstance("SHA256withRSA");
        signer.initSign(privateKey);
        signer.update(query.toString().getBytes(StandardCharsets.UTF_8));
        String sigB64 = Base64.getEncoder().encodeToString(signer.sign());
        query.append("&Signature=").append(URLEncoder.encode(sigB64, StandardCharsets.UTF_8));
        return query.toString();
    }

    /** 生成标准 IdP Metadata XML（含 HTTP-Redirect SSO/SLO 与签名 X.509 证书）。 */
    public String buildIdpMetadataXml(String ssoUrl, String sloUrl) {
        String bareCert = idpCertificatePem()
                .replace("-----BEGIN CERTIFICATE-----", "")
                .replace("-----END CERTIFICATE-----", "")
                .replaceAll("\\s", "");
        return "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<md:EntityDescriptor xmlns:md=\"urn:oasis:names:tc:SAML:2.0:metadata\" entityID=\"" + idpEntityId + "\">\n"
                + "  <md:IDPSSODescriptor protocolSupportEnumeration=\"urn:oasis:names:tc:SAML:2.0:protocol\">\n"
                + "    <md:KeyDescriptor use=\"signing\">\n"
                + "      <ds:KeyInfo xmlns:ds=\"http://www.w3.org/2000/09/xmldsig#\">\n"
                + "        <ds:X509Data><ds:X509Certificate>" + bareCert + "</ds:X509Certificate></ds:X509Data>\n"
                + "      </ds:KeyInfo>\n"
                + "    </md:KeyDescriptor>\n"
                + "    <md:SingleLogoutService Binding=\"urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect\" Location=\"" + sloUrl + "\"/>\n"
                + "    <md:SingleSignOnService Binding=\"urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST\" Location=\"" + ssoUrl + "/post\"/>\n"
                + "    <md:SingleSignOnService Binding=\"urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect\" Location=\"" + ssoUrl + "\"/>\n"
                + "  </md:IDPSSODescriptor>\n"
                + "</md:EntityDescriptor>\n";
    }

    private String issueResponseBase64(
            String nameId,
            String inResponseTo,
            String assertionId,
            Instant notOnOrAfter,
            SpKeyPair signingKeyPair) throws Exception {
        Assertion assertion = buildAssertion(
                nameId, inResponseTo, assertionId, "it-session-" + UUID.randomUUID(),
                notOnOrAfter, null, idpEntityId, acsUrl, SubjectConfirmation.METHOD_BEARER, null);
        signAssertion(assertion, signingKeyPair.getCertificatePem(), signingKeyPair.getPrivateKeyPem());
        Response response = buildResponseEnvelope(inResponseTo, idpEntityId);
        response.getAssertions().add(assertion);

        String xml = marshall(response);
        return Base64.getEncoder().encodeToString(xml.getBytes(StandardCharsets.UTF_8));
    }

    private Assertion buildAssertion(
            String nameId,
            String inResponseTo,
            String assertionId,
            String sessionIndex,
            Instant notOnOrAfter,
            Instant sessionNotOnOrAfter,
            String assertionIssuerValue,
            String recipientUrl,
            String confirmationMethod,
            Map<String, List<String>> attributes) {
        OpenSamlBootstrap.ensureInitialized();
        Instant now = Instant.now();

        Assertion assertion = buildObject(Assertion.DEFAULT_ELEMENT_NAME);
        assertion.setID(assertionId);
        assertion.setIssueInstant(now);

        if (assertionIssuerValue != null) {
            Issuer issuer = buildObject(Issuer.DEFAULT_ELEMENT_NAME);
            issuer.setValue(assertionIssuerValue);
            assertion.setIssuer(issuer);
        }

        NameID name = buildObject(NameID.DEFAULT_ELEMENT_NAME);
        name.setValue(nameId);
        name.setFormat("urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress");
        Subject subject = buildObject(Subject.DEFAULT_ELEMENT_NAME);
        subject.setNameID(name);
        SubjectConfirmation confirmation = buildObject(SubjectConfirmation.DEFAULT_ELEMENT_NAME);
        confirmation.setMethod(confirmationMethod);
        SubjectConfirmationData data = buildObject(SubjectConfirmationData.DEFAULT_ELEMENT_NAME);
        if (recipientUrl != null) {
            data.setRecipient(recipientUrl);
        }
        data.setNotOnOrAfter(notOnOrAfter);
        if (inResponseTo != null) {
            data.setInResponseTo(inResponseTo);
        }
        confirmation.setSubjectConfirmationData(data);
        subject.getSubjectConfirmations().add(confirmation);
        assertion.setSubject(subject);

        Conditions conditions = buildObject(Conditions.DEFAULT_ELEMENT_NAME);
        conditions.setNotBefore(now.minusSeconds(60));
        conditions.setNotOnOrAfter(notOnOrAfter);
        AudienceRestriction restriction = buildObject(AudienceRestriction.DEFAULT_ELEMENT_NAME);
        Audience audience = buildObject(Audience.DEFAULT_ELEMENT_NAME);
        audience.setURI(spEntityId);
        restriction.getAudiences().add(audience);
        conditions.getAudienceRestrictions().add(restriction);
        assertion.setConditions(conditions);

        AuthnStatement authnStatement = buildObject(AuthnStatement.DEFAULT_ELEMENT_NAME);
        authnStatement.setAuthnInstant(now);
        if (sessionIndex != null) {
            authnStatement.setSessionIndex(sessionIndex);
        }
        if (sessionNotOnOrAfter != null) {
            authnStatement.setSessionNotOnOrAfter(sessionNotOnOrAfter);
        }
        AuthnContext authnContext = buildObject(AuthnContext.DEFAULT_ELEMENT_NAME);
        AuthnContextClassRef classRef = buildObject(AuthnContextClassRef.DEFAULT_ELEMENT_NAME);
        classRef.setURI("urn:oasis:names:tc:SAML:2.0:ac:classes:Password");
        authnContext.setAuthnContextClassRef(classRef);
        authnStatement.setAuthnContext(authnContext);
        assertion.getAuthnStatements().add(authnStatement);

        if (attributes != null && !attributes.isEmpty()) {
            AttributeStatement attrStmt = buildObject(AttributeStatement.DEFAULT_ELEMENT_NAME);
            XSStringBuilder strBuilder = (XSStringBuilder) OpenSamlBootstrap.getBuilderFactory()
                    .getBuilder(XSString.TYPE_NAME);
            for (Map.Entry<String, List<String>> entry : attributes.entrySet()) {
                Attribute attr = buildObject(Attribute.DEFAULT_ELEMENT_NAME);
                attr.setName(entry.getKey());
                for (String val : entry.getValue()) {
                    XSString xsVal = strBuilder.buildObject(AttributeValue.DEFAULT_ELEMENT_NAME, XSString.TYPE_NAME);
                    xsVal.setValue(val);
                    attr.getAttributeValues().add(xsVal);
                }
                attrStmt.getAttributes().add(attr);
            }
            assertion.getAttributeStatements().add(attrStmt);
        }
        return assertion;
    }

    private Response buildResponseEnvelope(String inResponseTo, String responseIssuerValue) {
        OpenSamlBootstrap.ensureInitialized();
        Response response = buildObject(Response.DEFAULT_ELEMENT_NAME);
        response.setID("_resp-" + UUID.randomUUID());
        response.setIssueInstant(Instant.now());
        if (inResponseTo != null) {
            response.setInResponseTo(inResponseTo);
        }
        if (responseIssuerValue != null) {
            Issuer responseIssuer = buildObject(Issuer.DEFAULT_ELEMENT_NAME);
            responseIssuer.setValue(responseIssuerValue);
            response.setIssuer(responseIssuer);
        }
        Status status = buildObject(Status.DEFAULT_ELEMENT_NAME);
        StatusCode statusCode = buildObject(StatusCode.DEFAULT_ELEMENT_NAME);
        statusCode.setValue(StatusCode.SUCCESS);
        status.setStatusCode(statusCode);
        response.setStatus(status);
        return response;
    }

    private static String deflateAndBase64(String xml) throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        Deflater deflater = new Deflater(Deflater.DEFLATED, true);
        try (DeflaterOutputStream deflaterOut = new DeflaterOutputStream(bytesOut, deflater)) {
            deflaterOut.write(xml.getBytes(StandardCharsets.UTF_8));
        }
        deflater.end();
        return Base64.getEncoder().encodeToString(bytesOut.toByteArray());
    }

    private static String marshallXml(XMLObject object) throws Exception {
        Marshaller marshaller = OpenSamlBootstrap.getMarshallerFactory().getMarshaller(object);
        Element dom = marshaller.marshall(object);
        TransformerFactory tf = TransformerFactory.newInstance();
        Transformer transformer = tf.newTransformer();
        transformer.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "yes");
        StringWriter writer = new StringWriter();
        transformer.transform(new DOMSource(dom), new StreamResult(writer));
        return writer.toString();
    }

    @SuppressWarnings("unchecked")
    private static <T> T buildObject(QName qName) {
        return (T) OpenSamlBootstrap.getBuilderFactory().getBuilder(qName).buildObject(qName);
    }

    private static void signAssertion(Assertion assertion, String certPem, String privateKeyPem) throws Exception {
        X509Certificate cert = SamlPemUtil.parseCertificate(certPem);
        PrivateKey privateKey = SamlPemUtil.parsePrivateKey(privateKeyPem);
        BasicX509Credential credential = new BasicX509Credential(cert, privateKey);

        Signature signature = buildObject(Signature.DEFAULT_ELEMENT_NAME);
        signature.setSigningCredential(credential);
        signature.setSignatureAlgorithm(SignatureConstants.ALGO_ID_SIGNATURE_RSA_SHA256);
        signature.setCanonicalizationAlgorithm(SignatureConstants.ALGO_ID_C14N_EXCL_OMIT_COMMENTS);
        assertion.setSignature(signature);

        Marshaller marshaller = OpenSamlBootstrap.getMarshallerFactory().getMarshaller(assertion);
        marshaller.marshall(assertion);
        Signer.signObject(signature);
    }

    private static String marshall(Response response) throws Exception {
        Marshaller marshaller = OpenSamlBootstrap.getMarshallerFactory().getMarshaller(response);
        Element dom = marshaller.marshall(response);
        TransformerFactory tf = TransformerFactory.newInstance();
        Transformer transformer = tf.newTransformer();
        transformer.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "no");
        StringWriter writer = new StringWriter();
        transformer.transform(new DOMSource(dom), new StreamResult(writer));
        return writer.toString();
    }
}
