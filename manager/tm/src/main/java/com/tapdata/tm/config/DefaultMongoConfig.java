package com.tapdata.tm.config;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.tapdata.tm.dag.convert.DagDeserializeConvert;
import com.tapdata.tm.dag.convert.DagSerializeConvert;
import com.tapdata.tm.monitor.service.MeasurementServiceV2;
import com.tapdata.tm.monitoringlogs.service.MonitoringLogsService;
import io.tapdata.mongodb.utils.SSLUtil;
import lombok.SneakyThrows;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.core.convert.converter.Converter;
import org.springframework.data.convert.ReadingConverter;
import org.springframework.data.convert.WritingConverter;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.config.AbstractMongoClientConfiguration;
import org.springframework.data.mongodb.core.convert.*;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.gridfs.GridFsTemplate;
import org.springframework.data.mongodb.repository.config.EnableMongoRepositories;

import java.time.DateTimeException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.TimeZone;

@Configuration
@EnableMongoRepositories(mongoTemplateRef = "mongoTemplate", basePackages = {"com.tapdata.tm"},
        excludeFilters = @ComponentScan.Filter(type = FilterType.ASSIGNABLE_TYPE, value = {MonitoringLogsService.class, MeasurementServiceV2.class}))
public class DefaultMongoConfig extends AbstractMongoClientConfiguration {

    @Value("${spring.data.mongodb.default.uri}")
    private String uri;
    @Value("${spring.data.mongodb.ssl}")
    private boolean ssl;
    @Value("${spring.data.mongodb.caPath}")
    private String caPath;
    @Value("${spring.data.mongodb.keyPath}")
    private String keyPath;
    @Value("${spring.data.mongodb.sslPass}")
    private String sslPass;

    @Bean(name = "mongoCusConversions")
    @Primary
    public MongoCustomConversions mongoCustomConversions() {
        List<Object> converters = new ArrayList<>();
        converters.add(new DagSerializeConvert());
        converters.add(new DagDeserializeConvert());
        converters.add(new TimeZoneToStringConverter());
        converters.add(new StringToTimeZoneConverter());

        // Spring Data MongoDB 5.x (Spring Boot 4) changed the default BigDecimalRepresentation
        // from STRING to UNSPECIFIED, and the MongoDB driver has no codec for BigInteger/BigDecimal
        // in that mode. Explicitly restore STRING so BigInteger/BigDecimal values (e.g. field
        // default values derived from unsigned BIGINT columns) are persisted as strings instead of
        // failing to encode or silently becoming Decimal128. The framework supplies the symmetric
        // read converters, so no hand-written BigInteger*Converter is needed. This string format
        // must be settled before any BigInteger/BigDecimal value is persisted; switching it later
        // would strand existing documents in the previous representation.
        return MongoCustomConversions.create(adapter -> adapter
                .registerConverters(converters)
                .bigDecimal(MongoCustomConversions.BigDecimalRepresentation.STRING));
    }

    @SneakyThrows
    @Override
    protected MongoClientSettings mongoClientSettings() {
        return SSLUtil.mongoClientSettings(ssl, keyPath, caPath, sslPass, uri);
    }

    @Override
    public MappingMongoConverter mappingMongoConverter(MongoDatabaseFactory databaseFactory,
                                                       @Qualifier("mongoCusConversions") MongoCustomConversions conversions,
                                                       MongoMappingContext mappingContext) {
        return super.mappingMongoConverter(databaseFactory, conversions, mappingContext);
    }

    @Bean
    public GridFsTemplate gridFsTemplate(MongoDatabaseFactory mongoDbFactory, MongoConverter converter) {
        return new GridFsTemplate(mongoDbFactory, converter);
    }

    @Override
    protected String getDatabaseName() {
        return getConnectionString().getDatabase();
    }

    protected ConnectionString getConnectionString() {
        return new ConnectionString(uri);
    }

    public static TimeZone parseStrictTimeZone(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("TimeZone must not be blank");
        }
        String trimmed = raw.trim();
        try {
            return TimeZone.getTimeZone(ZoneId.of(trimmed));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Invalid timeZone: " + raw, e);
        }
    }

    @WritingConverter
    private static class TimeZoneToStringConverter implements Converter<TimeZone, String> {
        @Override
        public String convert(TimeZone source) {
            return source == null ? null : source.getID();
        }
    }

    @ReadingConverter
    private static class StringToTimeZoneConverter implements Converter<String, TimeZone> {
        @Override
        public TimeZone convert(String source) {
            return source == null ? null : parseStrictTimeZone(source);
        }
    }
}
