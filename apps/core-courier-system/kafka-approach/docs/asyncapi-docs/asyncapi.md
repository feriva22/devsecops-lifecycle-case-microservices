# Core Courier System 1.0.0 documentation

* Default content type: [application/json](https://www.iana.org/assignments/media-types/application/json)

Event-driven messaging specification for the Core Courier System.
Three microservices (first-mile, mid-mile, last-mile) communicate via Apache Kafka
to track package lifecycle from pickup through sorting to final delivery.


## Table of Contents

* [Servers](#servers)
  * [development](#development-server)
* [Operations](#operations)
  * [SEND package.picked_up](#send-packagepicked_up-operation)
  * [RECEIVE package.picked_up](#receive-packagepicked_up-operation)
  * [SEND package.in_transit](#send-packagein_transit-operation)
  * [RECEIVE package.in_transit](#receive-packagein_transit-operation)
  * [SEND package.delivered](#send-packagedelivered-operation)
  * [SEND package.delivery_failed](#send-packagedelivery_failed-operation)

## Servers

### `development` Server

* URL: `kafka://kafka:9092/`
* Protocol: `kafka`

Single-node KRaft broker (development)

#### Security

##### Security Requirement 1

  * security.protocol: PLAINTEXT







## Operations

### SEND `package.picked_up` Operation

*Publish package picked up event*

* Operation ID: `publishPackagePickedUp`

Emitted by first-mile when a courier successfully picks up a package.
Consumed by mid-mile for sorting and transit assignment.


#### `kafka` Channel specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| partitions | - | - | `"3"` | - | - |
| replicas | - | - | `"1"` | - | - |
| topicConfiguration | - | - | - | - | - |
| topicConfiguration.retention.ms | - | - | `"604800000"` | - | - |
| topicConfiguration.cleanup.policy | - | - | - | - | - |
| topicConfiguration.cleanup.policy.0 (index) | - | - | `"delete"` | - | - |

#### `kafka` Operation specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| clientId | string | - | allowed (`"first-mile"`) | - | - |

#### Message Package Picked Up `PackagePickedUp`

*A package has been picked up by a courier*

* Message ID: `packagePickedUpMessage`
* Content type: [application/json](https://www.iana.org/assignments/media-types/application/json)

##### Headers

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | - | - | - | **additional properties are allowed** |
| traceparent | string | W3C Trace Context propagation header | - | - | - |
| tracestate | string | W3C Trace State header | - | - | - |

> Examples of headers _(generated)_

```json
{
  "traceparent": "string",
  "tracestate": "string"
}
```


##### Payload

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | Event emitted when a courier picks up a package from sender | - | - | **additional properties are allowed** |
| package_id | string | Unique identifier for the package | examples (`"a1b2c3d4-e5f6-7890-abcd-ef1234567890"`) | format (`uuid`) | **required** |
| status | string | Package status at this stage | allowed (`"picked_up"`) | - | **required** |
| weight_kg | number | Package weight in kilograms | examples (`2.5`) | format (`double`), [ 0.1 .. 50 ] | **required** |
| priority | string | Delivery priority level | allowed (`"standard"`, `"express"`, `"same-day"`) | - | **required** |
| courier_id | string | Identifier of the courier who picked up the package | - | format (`uuid`) | **required** |
| pickup_time | string | ISO 8601 timestamp of when the package was picked up | examples (`"2026-05-24T10:30:00Z"`) | format (`date-time`) | **required** |
| origin_hub | string | Hub where the package was picked up | examples (`"hub-jakarta-01"`) | - | **required** |
| correlation_id | string | Trace ID from first-mile for cross-service trace correlation | examples (`"4bf92f3577b34da6a3ce929d0e0e4736"`) | - | **required** |

> Examples of payload _(generated)_

```json
{
  "package_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "status": "picked_up",
  "weight_kg": 2.5,
  "priority": "standard",
  "courier_id": "e5eb1b54-d6fe-4c0e-9ed7-ae2f5edcf2d5",
  "pickup_time": "2026-05-24T10:30:00Z",
  "origin_hub": "hub-jakarta-01",
  "correlation_id": "4bf92f3577b34da6a3ce929d0e0e4736"
}
```


#### `kafka` Message specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| key | string | package_id used for partition assignment | - | - | - |


### RECEIVE `package.picked_up` Operation

*Consume picked up events for sorting*

* Operation ID: `consumePackagePickedUp`

Emitted by first-mile when a courier successfully picks up a package.
Consumed by mid-mile for sorting and transit assignment.


#### `kafka` Channel specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| partitions | - | - | `"3"` | - | - |
| replicas | - | - | `"1"` | - | - |
| topicConfiguration | - | - | - | - | - |
| topicConfiguration.retention.ms | - | - | `"604800000"` | - | - |
| topicConfiguration.cleanup.policy | - | - | - | - | - |
| topicConfiguration.cleanup.policy.0 (index) | - | - | `"delete"` | - | - |

#### `kafka` Operation specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| groupId | string | - | allowed (`"mid-mile-group"`) | - | - |

#### Message Package Picked Up `PackagePickedUp`

*A package has been picked up by a courier*

* Message ID: `packagePickedUpMessage`
* Content type: [application/json](https://www.iana.org/assignments/media-types/application/json)

##### Headers

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | - | - | - | **additional properties are allowed** |
| traceparent | string | W3C Trace Context propagation header | - | - | - |
| tracestate | string | W3C Trace State header | - | - | - |

> Examples of headers _(generated)_

```json
{
  "traceparent": "string",
  "tracestate": "string"
}
```


##### Payload

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | Event emitted when a courier picks up a package from sender | - | - | **additional properties are allowed** |
| package_id | string | Unique identifier for the package | examples (`"a1b2c3d4-e5f6-7890-abcd-ef1234567890"`) | format (`uuid`) | **required** |
| status | string | Package status at this stage | allowed (`"picked_up"`) | - | **required** |
| weight_kg | number | Package weight in kilograms | examples (`2.5`) | format (`double`), [ 0.1 .. 50 ] | **required** |
| priority | string | Delivery priority level | allowed (`"standard"`, `"express"`, `"same-day"`) | - | **required** |
| courier_id | string | Identifier of the courier who picked up the package | - | format (`uuid`) | **required** |
| pickup_time | string | ISO 8601 timestamp of when the package was picked up | examples (`"2026-05-24T10:30:00Z"`) | format (`date-time`) | **required** |
| origin_hub | string | Hub where the package was picked up | examples (`"hub-jakarta-01"`) | - | **required** |
| correlation_id | string | Trace ID from first-mile for cross-service trace correlation | examples (`"4bf92f3577b34da6a3ce929d0e0e4736"`) | - | **required** |

> Examples of payload _(generated)_

```json
{
  "package_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "status": "picked_up",
  "weight_kg": 2.5,
  "priority": "standard",
  "courier_id": "e5eb1b54-d6fe-4c0e-9ed7-ae2f5edcf2d5",
  "pickup_time": "2026-05-24T10:30:00Z",
  "origin_hub": "hub-jakarta-01",
  "correlation_id": "4bf92f3577b34da6a3ce929d0e0e4736"
}
```


#### `kafka` Message specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| key | string | package_id used for partition assignment | - | - | - |


### SEND `package.in_transit` Operation

*Publish package in-transit event after sorting*

* Operation ID: `publishPackageInTransit`

Emitted by mid-mile after sorting and transit assignment.
Consumed by last-mile for delivery attempts.


#### `kafka` Channel specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| partitions | - | - | `"10"` | - | - |
| replicas | - | - | `"1"` | - | - |
| topicConfiguration | - | - | - | - | - |
| topicConfiguration.retention.ms | - | - | `"604800000"` | - | - |
| topicConfiguration.cleanup.policy | - | - | - | - | - |
| topicConfiguration.cleanup.policy.0 (index) | - | - | `"delete"` | - | - |

#### `kafka` Operation specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| clientId | string | - | allowed (`"mid-mile"`) | - | - |

#### Message Package In Transit `PackageInTransit`

*A package has been sorted and assigned to transit between hubs*

* Message ID: `packageInTransitMessage`
* Content type: [application/json](https://www.iana.org/assignments/media-types/application/json)

##### Headers

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | - | - | - | **additional properties are allowed** |
| traceparent | string | W3C Trace Context propagation header | - | - | - |
| tracestate | string | W3C Trace State header | - | - | - |

> Examples of headers _(generated)_

```json
{
  "traceparent": "string",
  "tracestate": "string"
}
```


##### Payload

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | Event emitted after sorting, with transit assignment details | - | - | **additional properties are allowed** |
| package_id | string | Unique identifier for the package | - | format (`uuid`) | **required** |
| status | string | Package status at this stage | allowed (`"in_transit"`) | - | **required** |
| weight_kg | number | Package weight in kilograms | - | format (`double`), [ 0.1 .. 50 ] | **required** |
| priority | string | Delivery priority level | allowed (`"standard"`, `"express"`, `"same-day"`) | - | **required** |
| courier_id | string | Identifier of the assigned courier | - | format (`uuid`) | **required** |
| pickup_time | string | Original pickup timestamp (carried forward) | - | format (`date-time`) | **required** |
| origin_hub | string | Hub where the package was picked up | examples (`"hub-jakarta-01"`) | - | **required** |
| destination_hub | string | Destination hub assigned during sorting | examples (`"hub-surabaya-01"`, `"hub-bandung-01"`, `"hub-semarang-01"`) | - | **required** |
| correlation_id | string | Trace ID from first-mile for cross-service trace correlation | - | - | **required** |
| transit_km | number | Distance in kilometers between origin and destination hub | examples (`350.5`) | format (`double`) | **required** |

> Examples of payload _(generated)_

```json
{
  "package_id": "82585450-66a8-4ff2-8a7e-8e7bec960ae1",
  "status": "in_transit",
  "weight_kg": 0.1,
  "priority": "standard",
  "courier_id": "e5eb1b54-d6fe-4c0e-9ed7-ae2f5edcf2d5",
  "pickup_time": "2019-08-24T14:15:22Z",
  "origin_hub": "hub-jakarta-01",
  "destination_hub": "hub-surabaya-01",
  "correlation_id": "string",
  "transit_km": 350.5
}
```


#### `kafka` Message specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| key | string | package_id used for partition assignment | - | - | - |


### RECEIVE `package.in_transit` Operation

*Consume in-transit events for delivery*

* Operation ID: `consumePackageInTransit`

Emitted by mid-mile after sorting and transit assignment.
Consumed by last-mile for delivery attempts.


#### `kafka` Channel specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| partitions | - | - | `"10"` | - | - |
| replicas | - | - | `"1"` | - | - |
| topicConfiguration | - | - | - | - | - |
| topicConfiguration.retention.ms | - | - | `"604800000"` | - | - |
| topicConfiguration.cleanup.policy | - | - | - | - | - |
| topicConfiguration.cleanup.policy.0 (index) | - | - | `"delete"` | - | - |

#### `kafka` Operation specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| groupId | string | - | allowed (`"last-mile-group"`) | - | - |

#### Message Package In Transit `PackageInTransit`

*A package has been sorted and assigned to transit between hubs*

* Message ID: `packageInTransitMessage`
* Content type: [application/json](https://www.iana.org/assignments/media-types/application/json)

##### Headers

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | - | - | - | **additional properties are allowed** |
| traceparent | string | W3C Trace Context propagation header | - | - | - |
| tracestate | string | W3C Trace State header | - | - | - |

> Examples of headers _(generated)_

```json
{
  "traceparent": "string",
  "tracestate": "string"
}
```


##### Payload

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | Event emitted after sorting, with transit assignment details | - | - | **additional properties are allowed** |
| package_id | string | Unique identifier for the package | - | format (`uuid`) | **required** |
| status | string | Package status at this stage | allowed (`"in_transit"`) | - | **required** |
| weight_kg | number | Package weight in kilograms | - | format (`double`), [ 0.1 .. 50 ] | **required** |
| priority | string | Delivery priority level | allowed (`"standard"`, `"express"`, `"same-day"`) | - | **required** |
| courier_id | string | Identifier of the assigned courier | - | format (`uuid`) | **required** |
| pickup_time | string | Original pickup timestamp (carried forward) | - | format (`date-time`) | **required** |
| origin_hub | string | Hub where the package was picked up | examples (`"hub-jakarta-01"`) | - | **required** |
| destination_hub | string | Destination hub assigned during sorting | examples (`"hub-surabaya-01"`, `"hub-bandung-01"`, `"hub-semarang-01"`) | - | **required** |
| correlation_id | string | Trace ID from first-mile for cross-service trace correlation | - | - | **required** |
| transit_km | number | Distance in kilometers between origin and destination hub | examples (`350.5`) | format (`double`) | **required** |

> Examples of payload _(generated)_

```json
{
  "package_id": "82585450-66a8-4ff2-8a7e-8e7bec960ae1",
  "status": "in_transit",
  "weight_kg": 0.1,
  "priority": "standard",
  "courier_id": "e5eb1b54-d6fe-4c0e-9ed7-ae2f5edcf2d5",
  "pickup_time": "2019-08-24T14:15:22Z",
  "origin_hub": "hub-jakarta-01",
  "destination_hub": "hub-surabaya-01",
  "correlation_id": "string",
  "transit_km": 350.5
}
```


#### `kafka` Message specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| key | string | package_id used for partition assignment | - | - | - |


### SEND `package.delivered` Operation

*Publish successful delivery event*

* Operation ID: `publishPackageDelivered`

Emitted by last-mile when a package is successfully delivered to the recipient.
Available for downstream analytics and notification services.


#### `kafka` Channel specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| partitions | - | - | `"10"` | - | - |
| replicas | - | - | `"1"` | - | - |
| topicConfiguration | - | - | - | - | - |
| topicConfiguration.retention.ms | - | - | `"604800000"` | - | - |
| topicConfiguration.cleanup.policy | - | - | - | - | - |
| topicConfiguration.cleanup.policy.0 (index) | - | - | `"delete"` | - | - |

#### `kafka` Operation specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| clientId | string | - | allowed (`"last-mile"`) | - | - |

#### Message Package Delivered `PackageDelivered`

*A package has been successfully delivered to the recipient*

* Message ID: `packageDeliveredMessage`
* Content type: [application/json](https://www.iana.org/assignments/media-types/application/json)

##### Headers

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | - | - | - | **additional properties are allowed** |
| traceparent | string | W3C Trace Context propagation header | - | - | - |
| tracestate | string | W3C Trace State header | - | - | - |

> Examples of headers _(generated)_

```json
{
  "traceparent": "string",
  "tracestate": "string"
}
```


##### Payload

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | Result of delivery attempt(s) — used for both success and failure events | - | - | **additional properties are allowed** |
| package_id | string | Unique identifier for the package | - | format (`uuid`) | **required** |
| status | string | Final delivery outcome | allowed (`"delivered"`, `"failed"`) | - | **required** |
| attempts | integer | Number of delivery attempts made | - | [ 1 .. 3 ] | **required** |
| delivered_at | string | ISO 8601 timestamp of successful delivery (null if failed) | examples (`"2026-05-24T14:22:00Z"`) | format (`date-time`) | - |
| receiver_name | string | Name of the person who received the package | examples (`"Recipient"`) | - | - |
| proof_type | string | Type of delivery proof collected | allowed (`"signature"`, `"photo"`, `"otp"`) | - | - |

> Examples of payload _(generated)_

```json
{
  "package_id": "82585450-66a8-4ff2-8a7e-8e7bec960ae1",
  "status": "delivered",
  "attempts": 1,
  "delivered_at": "2026-05-24T14:22:00Z",
  "receiver_name": "Recipient",
  "proof_type": "signature"
}
```


#### `kafka` Message specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| key | string | package_id used for partition assignment | - | - | - |


### SEND `package.delivery_failed` Operation

*Publish failed delivery event (DLQ)*

* Operation ID: `publishPackageDeliveryFailed`

Emitted by last-mile when all delivery attempts are exhausted.
Acts as a dead letter topic for failed deliveries requiring manual intervention.


#### `kafka` Channel specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| partitions | - | - | `"3"` | - | - |
| replicas | - | - | `"1"` | - | - |
| topicConfiguration | - | - | - | - | - |
| topicConfiguration.retention.ms | - | - | `"604800000"` | - | - |
| topicConfiguration.cleanup.policy | - | - | - | - | - |
| topicConfiguration.cleanup.policy.0 (index) | - | - | `"delete"` | - | - |

#### `kafka` Operation specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| clientId | string | - | allowed (`"last-mile"`) | - | - |

#### Message Package Delivery Failed `PackageDeliveryFailed`

*All delivery attempts exhausted — package returned to hub*

* Message ID: `packageDeliveryFailedMessage`
* Content type: [application/json](https://www.iana.org/assignments/media-types/application/json)

##### Headers

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | - | - | - | **additional properties are allowed** |
| traceparent | string | W3C Trace Context propagation header | - | - | - |
| tracestate | string | W3C Trace State header | - | - | - |

> Examples of headers _(generated)_

```json
{
  "traceparent": "string",
  "tracestate": "string"
}
```


##### Payload

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| (root) | object | Result of delivery attempt(s) — used for both success and failure events | - | - | **additional properties are allowed** |
| package_id | string | Unique identifier for the package | - | format (`uuid`) | **required** |
| status | string | Final delivery outcome | allowed (`"delivered"`, `"failed"`) | - | **required** |
| attempts | integer | Number of delivery attempts made | - | [ 1 .. 3 ] | **required** |
| delivered_at | string | ISO 8601 timestamp of successful delivery (null if failed) | examples (`"2026-05-24T14:22:00Z"`) | format (`date-time`) | - |
| receiver_name | string | Name of the person who received the package | examples (`"Recipient"`) | - | - |
| proof_type | string | Type of delivery proof collected | allowed (`"signature"`, `"photo"`, `"otp"`) | - | - |

> Examples of payload _(generated)_

```json
{
  "package_id": "82585450-66a8-4ff2-8a7e-8e7bec960ae1",
  "status": "delivered",
  "attempts": 1,
  "delivered_at": "2026-05-24T14:22:00Z",
  "receiver_name": "Recipient",
  "proof_type": "signature"
}
```


#### `kafka` Message specific information

| Name | Type | Description | Value | Constraints | Notes |
|---|---|---|---|---|---|
| key | string | package_id used for partition assignment | - | - | - |


