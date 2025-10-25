package com.brooks.sleepers.services;

import com.brooks.sleepers.models.Event;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.List;

@Service
public class  EventService{

    private final HadoopCatalog catalog;
    private final TableIdentifier tableId = TableIdentifier.of("db", "events");

    public EventService(HadoopCatalog catalog) {
        this.catalog = catalog;
        createTableIfNotExists();
    }

    private void createTableIfNotExists() {
        try {
            catalog.loadTable(tableId);
        } catch (Exception e) {
            Schema schema = new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "message", Types.StringType.get())
            );
            PartitionSpec spec = PartitionSpec.unpartitioned();

            catalog.createTable(tableId, schema, spec);
        }
    }

    public void writeEvents(List<Event> events) throws IOException {
        Table table = catalog.loadTable(tableId);

        OutputFile outputFile = table.io().newOutputFile(
                table.location() + "/data/file-" + System.currentTimeMillis() + ".parquet"
        );

        DataWriter<GenericRecord> writer = Parquet.writeData(outputFile)
                .schema(table.schema())
                .createWriterFunc(GenericParquetWriter::buildWriter)
                .overwrite()
                .withSpec(table.spec())
                .build();

        try {
            for (Event event : events) {
                GenericRecord record = GenericRecord.create(table.schema());
                record.setField("id", event.id());
                record.setField("message", event.message());
                writer.write(record);
            }
        } finally {
            writer.close();
        }

        AppendFiles append = table.newAppend();
        append.appendFile(writer.toDataFile());
        append.commit();
    }

    public List<Event> readAllEvents() throws IOException {
        Table table = catalog.loadTable(tableId);
        List<Event> results = new ArrayList<>();

        try (CloseableIterable<org.apache.iceberg.data.Record> records =
                     IcebergGenerics.read(table).build()) {

            for (Record record : records) {
                Long id = (Long) record.getField("id");
                String message = (String) record.getField("message");
                results.add(new Event(id, message));
            }
        }

        return results;
    }
}