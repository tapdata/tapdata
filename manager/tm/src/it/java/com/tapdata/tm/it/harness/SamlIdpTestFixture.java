package com.tapdata.tm.it.harness;

import com.tapdata.tm.sso.dto.SamlConfig;
import com.tapdata.tm.sso.dto.SpKeyPair;
import com.tapdata.tm.sso.security.OpenSamlBootstrap;
import com.tapdata.tm.sso.security.SamlPemUtil;
import com.tapdata.tm.sso.security.SpKeyPairGenerator;
import org.opensaml.core.xml.io.Marshaller;
import org.opensaml.saml.saml2.core.Assertion;
import org.opensaml.saml.saml2.core.Audience;
import org.opensaml.saml.saml2.core.AudienceRestriction;
import org.opensaml.saml.saml2.core.AuthnContext;
import org.opensaml.saml.saml2.core.AuthnContextClassRef;
import org.opensaml.saml.saml2.core.AuthnStatement;
import org.opensaml.saml.saml2.core.Conditions;
import org.opensaml.saml.saml2.core.Issuer;
import org.opensaml.saml.saml2.core.NameID;
import org.opensaml.saml.saml2.core.Response;
import org.opensaml.saml.saml2.core.Status;
import org.opensaml.saml.saml2.core.StatusCode;
import org.opensaml.saml.saml2.core.Subject;
import org.opensaml.saml.saml2.core.SubjectConfirmation;
import org.opensaml.saml.saml2.core.SubjectConfirmationData;
import org.opensaml.security.x509.BasicX509Credential;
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
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;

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

    private String issueResponseBase64(
            String nameId,
            String inResponseTo,
            String assertionId,
            Instant notOnOrAfter,
            SpKeyPair signingKeyPair) throws Exception {
        OpenSamlBootstrap.ensureInitialized();
        Instant now = Instant.now();

        Assertion assertion = buildObject(Assertion.DEFAULT_ELEMENT_NAME);
        assertion.setID(assertionId);
        assertion.setIssueInstant(now);

        Issuer issuer = buildObject(Issuer.DEFAULT_ELEMENT_NAME);
        issuer.setValue(idpEntityId);
        assertion.setIssuer(issuer);

        NameID name = buildObject(NameID.DEFAULT_ELEMENT_NAME);
        name.setValue(nameId);
        name.setFormat("urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress");
        Subject subject = buildObject(Subject.DEFAULT_ELEMENT_NAME);
        subject.setNameID(name);
        SubjectConfirmation confirmation = buildObject(SubjectConfirmation.DEFAULT_ELEMENT_NAME);
        confirmation.setMethod(SubjectConfirmation.METHOD_BEARER);
        SubjectConfirmationData data = buildObject(SubjectConfirmationData.DEFAULT_ELEMENT_NAME);
        data.setRecipient(acsUrl);
        data.setNotOnOrAfter(notOnOrAfter);
        data.setInResponseTo(inResponseTo);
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
        authnStatement.setSessionIndex("it-session-" + UUID.randomUUID());
        AuthnContext authnContext = buildObject(AuthnContext.DEFAULT_ELEMENT_NAME);
        AuthnContextClassRef classRef = buildObject(AuthnContextClassRef.DEFAULT_ELEMENT_NAME);
        classRef.setURI("urn:oasis:names:tc:SAML:2.0:ac:classes:Password");
        authnContext.setAuthnContextClassRef(classRef);
        authnStatement.setAuthnContext(authnContext);
        assertion.getAuthnStatements().add(authnStatement);

        signAssertion(assertion, signingKeyPair.getCertificatePem(), signingKeyPair.getPrivateKeyPem());

        Response response = buildObject(Response.DEFAULT_ELEMENT_NAME);
        response.setID("_resp-" + UUID.randomUUID());
        response.setIssueInstant(now);
        response.setInResponseTo(inResponseTo);
        Issuer responseIssuer = buildObject(Issuer.DEFAULT_ELEMENT_NAME);
        responseIssuer.setValue(idpEntityId);
        response.setIssuer(responseIssuer);
        Status status = buildObject(Status.DEFAULT_ELEMENT_NAME);
        StatusCode statusCode = buildObject(StatusCode.DEFAULT_ELEMENT_NAME);
        statusCode.setValue(StatusCode.SUCCESS);
        status.setStatusCode(statusCode);
        response.setStatus(status);
        response.getAssertions().add(assertion);

        String xml = marshall(response);
        return Base64.getEncoder().encodeToString(xml.getBytes(StandardCharsets.UTF_8));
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
