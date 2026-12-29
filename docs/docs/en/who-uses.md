---
search:
  boost: 2
---

# Projects using FastStream

Below are projects and organizations with public evidence involving **FastStream**: repository
and package dependencies, employer job postings, and individual team members' reports. Each section
identifies the evidence and its scope. Tools with a **FastStream** integration are listed separately.

!!! note "About this list"
    This list is compiled from public sources. Job requirements and personal accounts are not
    organization confirmations or proof of current production use. Inclusion does not imply
    endorsement, support, or any affiliation with the **FastStream** project. If your organization
    is listed and you would prefer not to be, [open an issue](https://github.com/ag2ai/faststream/issues/new){.external-link target="_blank"}
    and we will remove the entry.

## Science and Public Sector

| Name | Who they are | Project |
| --- | --- | --- |
| **ECMWF** | European Centre for Medium-Range Weather Forecasts | [IonBeam](https://github.com/ecmwf/IonBeam){.external-link target="_blank"} — streaming library for IoT data |
| **Hydro-Québec** | Quebec's public electricity utility | [building-intelligence](https://github.com/hq-opensource/building-intelligence){.external-link target="_blank"} — building data middleware, four services, plus predictive control |
| **it@M** | IT services provider of the City of Munich | [zammad-ai](https://github.com/it-at-m/zammad-ai){.external-link target="_blank"} — GenAI agent for Zammad, and [riski](https://github.com/it-at-m/riski){.external-link target="_blank"} |
| **Rubin Observatory / LSST** | Science Quality and Reliability Engineering (SQuaRE) team | [Safir](https://github.com/lsst-sqre/safir){.external-link target="_blank"} — their framework for FastAPI services |
| **NCATS (NIH) / PolusAI** | National Center for Advancing Translational Sciences | [aithena](https://github.com/PolusAI/aithena){.external-link target="_blank"} — RAG systems |
| **Catasto Open** | Italian land registry | [catasto-cdc](https://github.com/catasto-open/catasto-cdc){.external-link target="_blank"} — change data capture for property changes |
| **Data Cellar** | EU federated energy dataspace | [participant-template](https://github.com/Data-Cellar/participant-template){.external-link target="_blank"} — participant onboarding services |
| **LMDDC** | Luxembourg Media & Digital Design Centre | [alice.skilltech.tools](https://github.com/lmddc-lu/alice.skilltech.tools){.external-link target="_blank"} — educational chatbots grounded in course materials |
| **NHS Lancashire & South Cumbria SDE** | NHS secure data environment | [neulander](https://github.com/lsc-sde/neulander-core){.external-link target="_blank"} — three services |
| **Foundation Zero** | engineering research foundation | [Zero yacht project: Modbus bridge](https://github.com/foundation-zero/zero/pull/1081/files){.external-link target="_blank"} — the shared bridge uses FastStream's MQTT broker in the `power-tags`, `termodinamica`, and `hull-temperature` applications |
| **IT'IS Foundation** | Foundation for Research on Information Technologies in Society | [osparc-simcore](https://github.com/ITISFoundation/osparc-simcore){.external-link target="_blank"} — simulation framework |
| **CTIC** | CTIC Technology Centre, Spain | [connector-building-blocks](https://github.com/fundacionctic/connector-building-blocks){.external-link target="_blank"} — Eclipse Dataspace Components tooling |
| **QCrBox** | Quantum Crystallography Toolbox | [QCrBox](https://github.com/QCrBox/QCrBox){.external-link target="_blank"} — small-molecule crystallography |
| **NERSC** | National Energy Research Scientific Computing Center, US DOE | [interactEM](https://github.com/NERSC/interactEM){.external-link target="_blank"} |
| **HBB (AI·SW Maestro 17th)** | Dev team in AI·SW Maestro, a software talent programme in Korea | [Kkori-AI](https://github.com/SW-Maestro-17th-HBB/Kkori-AI){.external-link target="_blank"} — AI worker of Kkori, an interview-prep service: analyses uploaded resumes and generates interview reports |

## Companies

| Name | Who they are | Project |
| --- | --- | --- |
| **Red Hat** | enterprise open-source vendor | [qontract-reconcile](https://github.com/app-sre/qontract-reconcile){.external-link target="_blank"} — App-SRE reconciliation tooling |
| **Magnit Tech** | retail technology team | [MetaBridge engineering article](https://habr.com/ru/companies/magnit/articles/1085076/){.external-link target="_blank"} — the team describes using FastStream to handle Kafka events in a data-quality service that runs over 20,000 checks per day across more than 650 tables |
| **MWS** | MTS Web Services, digital product ecosystem | [data-rentgen](https://github.com/MTSWebServices/data-rentgen){.external-link target="_blank"} — data lineage |
| **Numberly** | marketing technology company | [reviewate](https://github.com/numberly/reviewate){.external-link target="_blank"} — AI code review agent |
| **Gravitate** | AI platform for the fuel supply chain | [bb-integrations-library](https://pypi.org/project/bb-integrations-library/){.external-link target="_blank"} — shared integration-job logic |
| **hao.vc** | builders of AI-autonomous orchestrators | [haolib](https://github.com/hao-vc/haolib){.external-link target="_blank"} — their default backend template |
| **JeanClode** | self-hosted coding agent | [GitHub pull request handler](https://github.com/jeanclode-hq/jeanclode/blob/01500c776c028f81967cae330e7b06ffdb9f1042/backend/api/routers/webhooks/github/pr_consumer.py#L17){.external-link target="_blank"} — consumes webhook events from Redis Streams |
| **KIWIQ** | multi-agent AI vendor | [kiwiq](https://github.com/rcortx/kiwiq){.external-link target="_blank"} — multi-agent orchestration platform |
| **Lemma** | runtime for agent-built software | [lemma-platform](https://github.com/lemma-work/lemma-platform){.external-link target="_blank"} — workspace where humans and AI agents work as one team |
| **Meaningfy** | data interoperability tools | [rdf-persistence](https://github.com/meaningfy-ws/rdf-persistence/blob/589e1bde66b5149e9e7611a455c2f678e4fef77f/rdf_persistence/events/adapters/redis_events.py#L90-L99){.external-link target="_blank"} — optional Redis Streams event bus for RDF applications |
| **paketmutfak.com.tr** | restaurant technology | [Croupier](https://github.com/PaketMutfak/croupier/blob/4d6d6d48e7cef534d2a8eb7b41d2b1094d90e611/src/croupier/main.py#L233-L251){.external-link target="_blank"} — consumes receipt printing jobs from a RabbitMQ queue for each branch |
| **spoo.me** | link management service | [spoo](https://github.com/spoo-me/spoo){.external-link target="_blank"} — API-first link management infrastructure |
| **EggAI** | agentic workforce automation | [EggAI](https://github.com/eggai-tech/EggAI){.external-link target="_blank"} — async-first multi-agent meta framework |
| **AgentArea** | control layer for agent teams | [agentarea](https://github.com/agentarea/agentarea){.external-link target="_blank"} — cloud-native AI agent orchestration |
| **xi.effect / Sovlium** | education platform | [xi.back-2](https://github.com/xi-effect/xi.back-2){.external-link target="_blank"} — main backend service |
| **Aeluin Technologies** | data integration and analytics vendor | [Galadril](https://github.com/Aeluin-Technologies/Galadril){.external-link target="_blank"} — causal analysis and system foresight platform |
| **Waldiez** | multi-agent AI orchestration platforms | [runner](https://github.com/waldiez/runner){.external-link target="_blank"} — deploys Waldiez flows |
| **traide AI** | AI for customs processes | [traide-core-python](https://github.com/traide/traide-core-python){.external-link target="_blank"} — shared library for their services |
| **TogetherCrew** | open-source community tooling | [hivemind-bot](https://github.com/TogetherCrew/hivemind-bot){.external-link target="_blank"} — their LLM bot |
| **TL;DR.tv** | TL;DR.tv platform team | [tldr-common](https://pypi.org/project/tldr-common/){.external-link target="_blank"} — shared utilities and models |

## Organizations Naming FastStream in Job Postings

These employer postings and their mirrors name FastStream in the team's stack, development
responsibilities, requirements or desirable skills. The distinction is recorded in each row:
requirements and alternative tools show demand for skills, but do not establish adoption.
Some roles involve client projects; unidentified clients are not counted as adopters.

All posting links below are archived snapshots from **2026-10-06**. These include closed and
historical postings, which describe the stated technologies at the time rather than current
hiring or confirmed production deployments. Locations refer to the vacancy's market or work location.

| Organization / vacancy market | What the posting says | Archived posting |
| --- | --- | --- |
| **AI Implementation Group — Tashkent, Uzbekistan** | **Requirements:** Python backend role accepts knowledge of one or more frameworks, including Django/Flask, FastAPI or FastStream; it does not identify an established FastStream stack. | [LinkedIn](https://web.archive.org/web/20261006052446/https://uz.linkedin.com/jobs/view/python-backend-at-ai-implementation-group-4249783780){.external-link target="_blank"}, archived 2026-10-06 |
| **Arnia Software — Romania** | **Requirements:** Senior Python developer for energy trading and risk management; experience with Python, FastAPI and FastStream. The end client is not identified. | [LinkedIn](https://web.archive.org/web/20261006052216/https://ro.linkedin.com/jobs/view/senior-python-developer-at-arnia-software-4348649393){.external-link target="_blank"}, archived 2026-10-06 |
| **Code Metal — United States, remote** | **Nice to have:** Senior backend engineer; event-driven architecture experience with tools such as Celery, FastStream or Kafka. FastStream is an example, not a declared dependency. | [Built In Boston](https://web.archive.org/web/20261006052101/https://www.builtinboston.com/job/senior-backend-engineer/8269424){.external-link target="_blank"}, archived 2026-10-06 |
| **Global Changer — Berlin, Germany** | **Team stack:** Senior Ruby backend role lists Python, FastAPI and FastStream under AI & Services, with NATS for messaging. | [Built In](https://web.archive.org/web/20261006054136/https://builtin.com/job/senior-backend-engineer-ruby-rails-m-f-d/9413156){.external-link target="_blank"}, archived 2026-10-06 |
| **HUDstats — Bulgaria, remote** | **Development responsibilities:** Backend engineer building Python services with FastAPI/FastStream for real-time esports computer vision and data processing. | [LinkedIn](https://web.archive.org/web/20261006053751/https://bg.linkedin.com/jobs/view/backend-engineer-at-hudstats-4438640236){.external-link target="_blank"}, archived 2026-10-06 |
| **mylantech GmbH — Bulgaria, remote** | **Development responsibilities:** Python application engineer building event-driven microservices with FastAPI and FastStream, alongside Kafka and Azure/Kubernetes. The end client is not identified. | [LinkedIn](https://web.archive.org/web/20261006053906/https://bg.linkedin.com/jobs/view/python-application-engineer-fastapi-streamlit-azure-%E2%80%93-bulgaria-remote-first-at-mylantech-gmbh-4406063518){.external-link target="_blank"}, archived 2026-10-06 |
| **Next Kraftwerke — Cologne, Germany** | **Team technologies:** Python developer for balancing energy and redispatch; Django, FastAPI and FastStream, with RabbitMQ and Azure. | [Employer career site](https://web.archive.org/web/20261006051827/https://www.next-kraftwerke.de/job/python-software-developer-balancing-energy-market-de){.external-link target="_blank"}, archived 2026-10-06 |
| **Octopus Energy Trading — London, UK** | **Team stack:** Software engineer; FastStream for streaming microservices supporting energy trading, alongside Redis, FastAPI and Airflow. | [Work in Green](https://web.archive.org/web/20261006053547/https://workingreen.jobs/offers/software-engineer-at-octopus-energy-london-gb){.external-link target="_blank"}, archived 2026-10-06 |
| **Partoo — Paris, France** | **Team stack:** Senior backend developer; FastStream alongside Python, FastAPI, Celery and SQLAlchemy. | [HubMub](https://web.archive.org/web/20261006054311/https://www.hubmub.com/jobs/1045650/senior-back-end-developer-cdi-paris-hfx){.external-link target="_blank"}, archived 2026-10-06 |
| **TripleTen / Nebius Academy — remote** | **Team stack and responsibilities:** Full-stack developer in the upskilling team; FastStream in the Python backend and Kafka/FastStream data-flow orchestration. | [Neo Remote Jobs](https://web.archive.org/web/20261006054406/https://neoremotejobs.com/jobs/full-stack-developer-upskilling-team-at-tripleten-1928){.external-link target="_blank"}, archived 2026-10-06 |
| **Unumbio — remote LATAM** | **Desirable skills:** Python PDF, scraping and ETL role; FastStream is one of the task-orchestration tools listed alongside Celery and RQ. | [LinkedIn](https://web.archive.org/web/20261006052331/https://co.linkedin.com/jobs/view/desarrolladoress-python-pdfs-scraping-etl-%E2%80%93-remoto-latam-at-unumbio-4364527617){.external-link target="_blank"}, archived 2026-10-06 |
| **Yolk — Tel Aviv District, Israel** | **Team stack:** Senior backend engineer for an AI sales-coaching platform; RabbitMQ and FastStream for messaging. | [LinkedIn](https://web.archive.org/web/20261006053707/https://il.linkedin.com/jobs/view/senior-back-end-developer-at-yolk-4370385045){.external-link target="_blank"}, archived 2026-10-06 |

Additional postings and organization-confirmed deployments are listed in
[ADOPTERS.md](https://github.com/ag2ai/faststream/blob/main/ADOPTERS.md){.external-link target="_blank"}.

## Usage Reported by Individual Team Members

These public accounts describe individual projects. They do not establish current or organization-wide adoption.

| Organization | Reported use | Source |
| --- | --- | --- |
| **Magalu Cloud — Brazil** | An archived CV lists FastStream, RabbitMQ, FastAPI and OpenStack for the first Load Balancing as a Service (LBaaS) product, December 2023–June 2024. | [Archived CV, p. 2](https://web.archive.org/web/20261006053249/https://www.lucasfrancaid.com/CV_Lucas_Franca.pdf){.external-link target="_blank"}, archived 2026-10-06 |
| **NtechLab** | An engineering article describes a shared service template that uses FastStream for publish/subscribe messaging. Six services are built on the template; the article does not identify which messaging features each service uses. | [NtechLab engineering article](https://habr.com/ru/companies/ntechlab/articles/1108482/){.external-link target="_blank"} |
| **Tessera** | An SDK incident report describes how stale credentials interrupted NATS publishing in a service using FastStream 0.7.1. | [Tessera Python SDK incident report and fix](https://github.com/tesserahq/tessera-sdk-py/pull/129){.external-link target="_blank"} |
| **Skan.ai** | An architecture case study describes using FastStream to decouple Skan.ai's event-processing application logic from RabbitMQ and enable future migration to Kafka or NATS. The article does not establish deployments on those other brokers. | [Architecture case study](https://medium.com/architecture-without-the-hype/how-we-scaled-our-architecture-10-lessons-from-skan-ai-67371cd9002d){.external-link target="_blank"}, published 2026-01-06 |
| **Tektome — Tokyo, Japan** | A project account describes a RabbitMQ and FastStream queue for ingesting, converting and extracting data from 3D models and large PDFs. | [Archived project account](https://web.archive.org/web/20261006053419/https://pumidol.com/){.external-link target="_blank"}, archived 2026-10-06 |

## Tools Shipping a FastStream Integration

These projects integrate with FastStream, analyze FastStream code, or document how to exchange messages with FastStream services. They are listed separately from application deployments.

| Name | Who they are | Integration |
| --- | --- | --- |
| **broker-kit** | TypeScript messaging library | [Interoperability guide](https://github.com/krowten/broker-kit/blob/da279ffffdf82ff130b22d96cad0e4a7a4f3f656/docs/recipes/faststream.md){.external-link target="_blank"} — exchange messages with FastStream services over RabbitMQ, NATS JetStream and Redis Streams |
| **DeepThought** | code analysis engine | [FastStream plugin](https://github.com/lukeaupiais/DeepThought/blob/8e1937fd53bd9e93954494faab1987495a3f49d0/src/deepthought/analysis/adapters/frameworks/faststream/README.md){.external-link target="_blank"} — identifies message destinations in subscribers, publishers and send calls |
| **Kurkik Review** | static analysis tool | [Messaging API analysis](https://kurkik.pavelon.dev/docs/review/){.external-link target="_blank"} — reads FastStream broker and router definitions to report messaging topology and configuration errors |
| **pyverge** | schema migration library | [FastStream adapter](https://github.com/JoHa-HQ/pyverge/blob/a878b83aae616488fb781b7b79eb6e4c78d49c61/docs/integrations/faststream/index.md){.external-link target="_blank"} — converts incoming and outgoing messages to the configured schema versions |
| **req-code-kb** | call chain analysis tool | [Message consumers](https://github.com/zhanglunet/req-code-kb/blob/75a0d215544397ee541508e2fc2686a5f41e1db3/docs/chain.md#L74){.external-link target="_blank"} — traces calls starting at `@broker.subscriber` handlers |
| **Pydantic Logfire** | observability platform from the **Pydantic** team | [FastStream integration](https://logfire.pydantic.dev/docs/integrations/event-streams/faststream/){.external-link target="_blank"} — documented and covered by CI tests |
| **RabbitMQ** | message broker | [client libraries and developer tools](https://www.rabbitmq.com/client-libraries/devtools){.external-link target="_blank"} — **FastStream** listed among the clients in the official documentation |
| **EMQX** | MQTT broker | [MQTT-Client-Examples](https://github.com/emqx/MQTT-Client-Examples){.external-link target="_blank"} — `mqtt-client-Python-FastStream` in the official client examples |
| **NATS** | messaging system | [official blog](https://nats.io/blog/){.external-link target="_blank"} — guest post on **FastStream** |
| **dependency-injector** | dependency injection framework | [examples/miniapps/faststream](https://github.com/ets-labs/python-dependency-injector/tree/master/examples/miniapps/faststream){.external-link target="_blank"} — plus a [documentation page](https://python-dependency-injector.ets-labs.org/){.external-link target="_blank"} |
| **dishka** | dependency injection framework | [dishka](https://github.com/reagento/dishka){.external-link target="_blank"} — built-in **FastStream** integration |
| **AnyDI** | dependency injection framework | [anydi](https://github.com/antonrh/anydi){.external-link target="_blank"} — built-in **FastStream** integration |
| **that-depends** | dependency injection framework | [that-depends](https://github.com/modern-python/that-depends){.external-link target="_blank"} — built-in **FastStream** integration |

## Community Brokers

These packages provide broker implementations for **FastStream** and are maintained outside the core repository.

* [`faststream-stomp`](https://github.com/community-of-python/stompman/tree/HEAD/packages/faststream-stomp){.external-link target="_blank"} - STOMP broker adapter from the `stompman` project
* [`faststream-azure-servicebus`](https://github.com/thomaslaich/faststream-azure-servicebus){.external-link target="_blank"} - community broker adapter for **Azure Service Bus** queues and topics
* [`faststream-gcp-pubsub`](https://github.com/powersemmi/faststream-gcp-pubsub){.external-link target="_blank"} - community broker adapter for **Google Cloud Pub/Sub** topics and subscriptions
* [`faststream-sqs-sns`](https://github.com/powersemmi/faststream-sqs-sns){.external-link target="_blank"} - community broker adapter for **Amazon SQS** queues with **SNS** topic publishing
* [`faststream-mq`](https://github.com/davzucky/faststream-mq){.external-link target="_blank"} - standalone IBM MQ adapter
* [`faststream-celery`](https://github.com/C3EQUALZz/faststream-celery){.external-link target="_blank"} - consumes tasks from **Celery** producers using Kombu transports
* [`faststream-sqlbroker`](https://github.com/faststream-community/faststream-sqlbroker){.external-link target="_blank"} - SQL-backed broker for transactional outbox workflows
* [`kubemq-faststream`](https://github.com/kubemq-io/kubemq-faststream){.external-link target="_blank"} - broker adapter for **KubeMQ** events, queues, commands, and queries

## Community Extensions

For additional broker implementations, see [Community Brokers](#community-brokers). The projects below provide client libraries, middleware, framework integrations, and other resources.

* [`zMQTT`](https://github.com/faststream-community/zMQTT){.external-link target="_blank"} - pure asyncio MQTT 3.1.1 and 5.0 client library, no **paho** dependency
* [`faststream-schema-registry`](https://github.com/mlovretovich/faststream-schema-registry){.external-link target="_blank"} - connects **FastStream** to the **Confluent** Schema Registry
* [`opentelemetry-instrumentation-faststream`](https://github.com/ashambalev/opentelemetry-instrumentation-faststream){.external-link target="_blank"} - **FastStream** instrumentation for **OpenTelemetry**
* [`faststream-prometheus`](https://gitlab.com/rocshers/python/faststream-prometheus){.external-link target="_blank"} - metrics collection for **Prometheus**
* [`faststream-compressors`](https://github.com/ulbwa/faststream-compressors){.external-link target="_blank"} - message compression middleware
* [`faststream-deadline-propagation`](https://github.com/ulbwa/faststream-deadline-propagation){.external-link target="_blank"} - deadline propagation for RPC requests
* [`faststream-outbox`](https://github.com/modern-python/faststream-outbox){.external-link target="_blank"} - transactional outbox backed by a **Postgres** table
* [`faststream-redis-timers`](https://github.com/modern-python/faststream-redis-timers){.external-link target="_blank"} - **Redis**-backed distributed timer scheduling
* [`faststream-concurrent-aiokafka`](https://github.com/modern-python/faststream-concurrent-aiokafka){.external-link target="_blank"} - concurrent message processing for **aiokafka**
* [`modern-di-faststream`](https://github.com/modern-python/modern-di-faststream){.external-link target="_blank"} - **modern-di** integration
* [`neva-faststream`](https://pypi.org/project/neva-faststream/){.external-link target="_blank"} - **Neva** integration with **Dishka** dependency injection and broker lifecycle management
* [`cliffracer-faststream`](https://pypi.org/project/cliffracer-faststream/){.external-link target="_blank"} - hosts **FastStream** brokers in **Cliffracer** services
* [`superjobs`](https://github.com/vschroeter/superjobs){.external-link target="_blank"} - pre-alpha typed asynchronous jobs over **NATS JetStream**, built on **FastStream**
* [`litestar-faststream`](https://github.com/hasansezertasan/litestar-faststream){.external-link target="_blank"} - **Litestar** integration for **FastStream** message brokers
* [`fast-healthchecks`](https://github.com/ZYLVEXT/fast-healthchecks){.external-link target="_blank"} - framework-agnostic health checks
* [`awesome-faststream`](https://github.com/lesnik512/awesome-faststream){.external-link target="_blank"} - curated list of libraries, tools, templates and resources

## Add Your Project

Using **FastStream** in production? There are two lists, and they serve different purposes.

**[`ADOPTERS.md`](https://github.com/ag2ai/faststream/blob/main/ADOPTERS.md){.external-link target="_blank"} — organization confirmations maintained by adopters themselves.**
Add your organization along with the brokers you run, your use case and your scale. That last part
is what other teams are really looking for, and only you can supply it. The quickest route is
[editing the file in the browser](https://github.com/ag2ai/faststream/edit/main/ADOPTERS.md){.external-link target="_blank"} —
GitHub opens the pull request for you. If you would rather not open one, comment on
[issue #3143](https://github.com/ag2ai/faststream/issues/3143){.external-link target="_blank"} and we will add the row for you.

**This page — compiled by us** from public repositories, package metadata, job postings and
attributed team-member reports. Include a public source and distinguish a dependency, a stated
team stack, a skill requirement or a personal account. If we have missed a project, open a pull request against
[`docs/docs/en/who-uses.md`](https://github.com/ag2ai/faststream/blob/main/docs/docs/en/who-uses.md){.external-link target="_blank"},
or comment on [issue #3143](https://github.com/ag2ai/faststream/issues/3143){.external-link target="_blank"}.

If you are listed on either and would prefer not to be, open an issue — no explanation needed and no questions asked.
