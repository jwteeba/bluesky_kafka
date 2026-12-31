# Bluesky live stream

Get live post stream from bluesky and materialize into ClickHouse and OpenSearch and power a polling dashboard.

# Tech Stack:
| Service | Responsibility |
|---|---|
| Bluesky Jetstream | Streams public post events |
| Spring Boot | Receives, validates and publishes events |
| Kafka | Durable event distribution and checkpointing |
| ClickHouse | Stores posts for analytical queries |
| OpenSearch | Indexes posts for text search |
| Actuator | Exposes application health and metrics |
| Vaadin Dashboard | Displays live posts, activity and pipeline health |

# TODO: 
- Full doc under construction

