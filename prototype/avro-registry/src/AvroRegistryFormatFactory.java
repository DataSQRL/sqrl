import java.util.Map;
import org.apache.flink.api.common.serialization.*;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.formats.avro.*;
import org.apache.flink.formats.avro.registry.confluent.*;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.*;
import org.apache.flink.table.connector.format.*;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.*;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

/** 'avro-confluent' with the non-legacy timestamp mapping, so that TIMESTAMP_LTZ is supported. */
public class AvroRegistryFormatFactory extends RegistryAvroFormatFactory {
  public static final String IDENTIFIER = "avro-registry";
  @Override public String factoryIdentifier() { return IDENTIFIER; }
  @Override public DecodingFormat<DeserializationSchema<RowData>> createDecodingFormat(DynamicTableFactory.Context context, ReadableConfig options) {
    FactoryUtil.validateFactoryOptions(this, options);
    var url = options.get(AvroConfluentFormatOptions.URL); Map<String, ?> props = buildOptionalPropertiesMap(options);
    return new ProjectableDecodingFormat<>() {
      @Override public DeserializationSchema<RowData> createRuntimeDecoder(DynamicTableSource.Context ctx, DataType physical, int[][] projections) {
        var produced = Projection.of(projections).project(physical); var rowType = (RowType) produced.getLogicalType();
        return new AvroRowDataDeserializationSchema(ConfluentRegistryAvroDeserializationSchema.forGeneric(AvroSchemaConverter.convertToSchema(rowType, false), url, props), AvroToRowDataConverters.createRowConverter(rowType, false), ctx.createTypeInformation(produced)); }
      @Override public ChangelogMode getChangelogMode() { return ChangelogMode.insertOnly(); } }; }
  @Override public EncodingFormat<SerializationSchema<RowData>> createEncodingFormat(DynamicTableFactory.Context context, ReadableConfig options) {
    FactoryUtil.validateFactoryOptions(this, options);
    var url = options.get(AvroConfluentFormatOptions.URL); Map<String, ?> props = buildOptionalPropertiesMap(options);
    var subject = options.getOptional(AvroConfluentFormatOptions.SUBJECT).orElseThrow(() -> new ValidationException("Option " + IDENTIFIER + ".subject is required for serialization"));
    return new EncodingFormat<>() {
      @Override public SerializationSchema<RowData> createRuntimeEncoder(DynamicTableSink.Context ctx, DataType consumed) {
        var rowType = (RowType) consumed.getLogicalType();
        return new AvroRowDataSerializationSchema(rowType, ConfluentRegistryAvroSerializationSchema.forGeneric(subject, AvroSchemaConverter.convertToSchema(rowType, false), url, props), RowDataToAvroConverters.createConverter(rowType, false)); }
      @Override public ChangelogMode getChangelogMode() { return ChangelogMode.insertOnly(); } }; }
}
