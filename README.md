# helsemelding-outbound-processing-service

Processes outbound dialog messages from Kafka. The service receives JSON messages, validates the Kafka record and message payload, converts valid messages to XML, and publishes either the XML payload or a structured error message.

## Flow

```text
helsemelding.dialog.out
    |
    v
MessageReceiver
    |
    v
MessageProcessingService
    |
    +-- invalid record/message --> helsemelding.dialog.out.error
    |
    +-- valid JSON --> message-converter --> helsemelding.dialog.out.xml
```

The XML topic is consumed by `helsemelding-outbound-message-service`, which routes messages via eMottak or the NHN Messages API based on the `ediVersion` header.

Set `PROVIDER_OFFICE_SYSTEMS` to a comma-separated list of office systems that should use EDI 1.0 via eMottak, for example `Webmed`. Matching ignores case and surrounding whitespace. Messages with a missing, blank, or unlisted office system use EDI 2.0. The XML topic includes the `officeSystem` header when the provider registry supplies a non-blank value.

Successfully converted XML messages are published with `OutgoingDialogMessage.id` as the Kafka key. Error messages are published without a Kafka key.

The incoming `sourceSystem` Kafka header is forwarded unchanged to the XML topic. 
On the error topic, the source system is included in the JSON payload, not as a Kafka header.

## Validation

The service validates:

- Kafka record value exists and is not empty
- Kafka record has a non-empty `sourceSystem` header
- Kafka record value is a valid outgoing dialog message according to the JSON schema

Validation and conversion failures are published to the error topic.

## Topics

Default topic config:

- Input JSON: `helsemelding.dialog.out`
- Output XML: `helsemelding.dialog.out.xml`
- Error messages: `helsemelding.dialog.out.error`

## Error Message

Example error message:

```json
{
  "processedAt": "2026-05-21T12:15:42.184Z",
  "sourceSystem": "UNKNOWN",
  "errors": [
    {
      "category": "VALIDATION",
      "code": "MISSING_SOURCE_SYSTEM_HEADER",
      "message": "Kafka record header 'sourceSystem' is missing or empty"
    }
  ],
  "originalMessage": {
    "createdAt": "2026-05-21T12:15:41.901Z",
    "payload": "{\"hello\":\"world\"}"
  }
}
```

Conversion failures may originate from message conversion, PDL lookups, or provider registry lookups.

Error codes:

- `INVALID_KAFKA_VALUE`
- `MISSING_SOURCE_SYSTEM_HEADER`
- `INVALID_MESSAGE`
- `CONVERSION_ERROR`
- `MESSAGE_ID_EXTRACTION_ERROR`
- `PDL_ERROR`
- `PROVIDER_REGISTRY_ERROR`
- `SIGNING_ERROR`
