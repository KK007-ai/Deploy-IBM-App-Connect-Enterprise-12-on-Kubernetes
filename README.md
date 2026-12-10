<div align="center">

# Deploy IBM App Connect Enterprise 12 on Kubernetes

### End-to-end guide: ACE Toolkit → IBM MQ → BAR → IBM App Connect Operator → Kubernetes

<p>
  <img alt="IBM ACE 12" src="https://img.shields.io/badge/IBM-ACE%2012-052FAD?style=for-the-badge&logo=ibm&logoColor=white">
  <img alt="Kubernetes" src="https://img.shields.io/badge/Kubernetes-Deployment-326CE5?style=for-the-badge&logo=kubernetes&logoColor=white">
  <img alt="IBM MQ" src="https://img.shields.io/badge/IBM-MQ-1F70C1?style=for-the-badge&logo=ibm&logoColor=white">
  <img alt="Documentation" src="https://img.shields.io/badge/Guide-Step--by--Step-16865D?style=for-the-badge">
</p>

**A practical implementation blueprint for building, packaging, deploying, validating, and operating an IBM App Connect Enterprise (ACE) 12 integration on Kubernetes with IBM MQ.**

[Architecture](#-solution-architecture) · [Prerequisites](#-prerequisites) · [Build the flow](#-build-the-ace-toolkit-flow) · [Deploy](#-deploy-to-kubernetes) · [Validate](#-validate-the-deployment) · [Troubleshoot](#-troubleshooting)

</div>

---

> [!IMPORTANT]
> **Version and environment accuracy:** ACE 12 fix packs, IBM App Connect Operator releases, Kubernetes versions, custom-resource fields, and configuration types must be checked as a supported combination. This README is a worked implementation pattern, not a universal manifest for every release. Before deployment, validate every API field against the CRD installed in your cluster and the IBM documentation for your exact release.

> [!CAUTION]
> **Production security:** Do not commit passwords, entitlement keys, private keys, or certificates to Git. Do not disable MQ channel authentication or expose an MQ listener publicly. Use your organisation's approved secrets, TLS, network, RBAC, and change-management processes.

## 📚 Table of contents

<details open>
<summary><strong>Click to expand or collapse the guide sections</strong></summary>

1. [Project overview](#-project-overview)
2. [Solution architecture](#-solution-architecture)
3. [Example message flow](#-example-message-flow)
4. [Prerequisites](#-prerequisites)
5. [Implementation roadmap](#-implementation-roadmap)
6. [Prepare Kubernetes](#1-prepare-kubernetes)
7. [Configure IBM MQ](#2-prepare-ibm-mq)
8. [Build the ACE Toolkit flow](#3-build-the-ace-toolkit-flow)
9. [Configure MQ connectivity and credentials](#4-configure-mq-connectivity-and-credentials)
10. [Build and publish the BAR](#5-build-and-publish-the-bar)
11. [Install and verify the Operator](#6-install-and-verify-the-ibm-app-connect-operator)
12. [Deploy the IntegrationRuntime](#7-deploy-the-integrationruntime)
13. [Validate the deployment](#-validate-the-deployment)
14. [Transactions and reliability](#-transactions-and-reliability)
15. [Monitoring and operations](#-monitoring-and-operations)
16. [Troubleshooting](#-troubleshooting)
17. [Rollback strategy](#-rollback-strategy)
18. [Production readiness checklist](#-production-readiness-checklist)
19. [Useful commands](#-quick-command-reference)
20. [Official references](#-official-documentation)

</details>

---

## 🎯 Project overview

This guide walks through a queue-driven order integration:

- ACE consumes JSON order messages from an IBM MQ input queue.
- ESQL validates and transforms the message.
- ACE writes successful messages to a processed queue.
- Handled application errors are routed to an error queue.
- Kubernetes hosts the ACE runtime, while the IBM App Connect Operator manages the `IntegrationRuntime` custom resource.
- Environment-specific configuration and credentials are supplied independently from the BAR artifact.

### Example project components

| Component | Example name | Responsibility |
|---|---|---|
| ACE application | `OrderIntakeApp` | Packages integration assets |
| Message flow | `OrderIntakeFlow` | Coordinates order processing |
| MQInput node | `ReadIncomingOrder` | Reads `ORDERS.IN` |
| Compute node | `ValidateAndTransformOrder` | Validates and transforms JSON |
| MQOutput node | `WriteProcessedOrder` | Writes `ORDERS.PROCESSED` |
| Policy project | `MQPolicies` | Holds environment-specific MQ policy |
| MQEndpoint policy | `MQ_ORDERS_PROD` | Defines MQ client connection settings |
| Kubernetes namespace | `ace-prod` | Isolates the production runtime |
| IntegrationRuntime | `order-intake-prod` | Declares the ACE runtime deployment |

### Queue design

| Queue | Purpose |
|---|---|
| `ORDERS.IN` | Incoming order messages |
| `ORDERS.PROCESSED` | Successfully transformed messages |
| `ORDERS.ERROR` | Application-level error messages |
| `ORDERS.BACKOUT` | Messages moved after configured backout handling |
| Queue-manager DLQ | Queue-manager-level undeliverable messages, if configured |

> [!NOTE]
> `ORDERS.ERROR`, `ORDERS.BACKOUT`, and the queue-manager dead-letter queue serve different operational purposes. Define their routing, ownership, alerting, retention, and replay procedures explicitly with the MQ operations team.

## 🏗️ Solution architecture

The architecture separates application development, release management, Kubernetes runtime management, and the external MQ messaging platform.

```mermaid
flowchart TB
    subgraph DEV["Development and build"]
        DEV1["Developer workstation"]
        TK["IBM ACE Toolkit"]
        APP["OrderIntakeApp<br/>OrderIntakeFlow + MQPolicies"]
        GIT["Git repository"]
        CI["CI pipeline<br/>Build • Test • Scan"]
        BAR["Versioned immutable BAR"]
        DEV1 --> TK --> APP --> GIT --> CI --> BAR
    end

    subgraph K8S["Kubernetes cluster • ace-prod namespace"]
        OP["IBM App Connect Operator"]
        IR["IntegrationRuntime CR"]
        POD1["ACE runtime pod 1"]
        POD2["ACE runtime pod 2"]
        CFG["Configuration resources<br/>setdbparms / approved TLS material"]
        OP --> IR
        IR --> POD1
        IR --> POD2
        CFG -. supplied to .-> IR
        BAR --> IR
    end

    subgraph MQ["External IBM MQ platform"]
        LST["MQ listener<br/>TLS / approved port"]
        QM["Queue manager<br/>QM.ORDERS.01"]
        QIN[("ORDERS.IN")]
        QOUT[("ORDERS.PROCESSED")]
        QERR[("ORDERS.ERROR")]
        QBO[("ORDERS.BACKOUT / DLQ")]
        LST --> QM
        QM --- QIN
        QM --- QOUT
        QM --- QERR
        QM --- QBO
    end

    PROD["Order producer"] --> QIN
    POD1 -. MQ client connection .-> LST
    POD2 -. MQ client connection .-> LST
    POD1 -->|"MQGET / process / MQPUT"| QM
    POD2 -->|"MQGET / process / MQPUT"| QM
    QOUT --> CON["Downstream consumer"]
```

### Important connectivity concept

ACE runtime pods **initiate MQ client connections** to the MQ listener. In this queue-consumer design, MQ does not push messages into ACE through a Kubernetes Service. The ACE MQInput node retrieves messages through the MQ client connection.

A Kubernetes Service or Ingress is relevant when you expose an HTTP/API endpoint; it is not normally required just to connect an ACE MQInput node to a remote MQ queue manager.

## 🔁 Example message flow

```mermaid
flowchart LR
    IN[("ORDERS.IN")] --> MQI["MQInput<br/>ReadIncomingOrder"]
    MQI --> CMP["Compute<br/>ValidateAndTransformOrder"]
    CMP -->|Valid| OUT[("ORDERS.PROCESSED")]
    CMP -->|Handled application error| ERR["Error Compute"]
    ERR --> ERRQ[("ORDERS.ERROR")]
    MQI -. "Retrieval / poison-message handling" .-> BOQ[("ORDERS.BACKOUT / DLQ")]
```

**Expected behaviour**

1. A producer places an order message on `ORDERS.IN`.
2. `MQInput` retrieves the message.
3. `Compute` validates required fields and builds the output JSON.
4. A successful message is sent to `ORDERS.PROCESSED`.
5. A handled business/application error follows the configured error path to `ORDERS.ERROR`.
6. Repeated retrieval failures and poison messages follow the separately configured backout/DLQ strategy.

The precise node terminal wiring and transaction outcome must be tested in the installed ACE fix pack. Do not assume that every error terminal automatically means the same thing as a successful application-level error route.

## 🧰 Prerequisites

Before starting, confirm that you have:

| Requirement | Why it is needed | Check / action |
|---|---|---|
| IBM ACE 12 Toolkit | Create the application, flow, ESQL, and BAR | Confirm Toolkit/runtime compatibility |
| IBM MQ access | Provide queue manager, listener, channels, and queues | Coordinate with MQ administrator |
| Kubernetes cluster | Host the ACE runtime | Confirm IBM-supported Kubernetes version |
| `kubectl` | Manage Kubernetes resources | `kubectl version --client` |
| Helm | Install Operator when using Helm method | `helm version` |
| IBM entitlement key | Pull entitled IBM images | Obtain through approved IBM entitlement process |
| IBM license | Run ACE under the purchased license | Confirm license identifier and use |
| Artifact repository | Store immutable BAR releases | Confirm cluster access and authentication |
| TLS certificates | Secure MQ connections where required | Obtain PKI-approved trust/key material |
| RBAC permissions | Create and inspect runtime resources | Request least-privilege access |

> [!WARNING]
> Do not select Kubernetes or Operator versions by guesswork. Use the IBM support matrix and installation documentation for the exact ACE fix pack and Operator release you intend to run.

## 🗺️ Implementation roadmap

```mermaid
flowchart TD
    A["1. Confirm versions and access"] --> B["2. Prepare Kubernetes namespace"]
    B --> C["3. Prepare IBM MQ objects and security"]
    C --> D["4. Develop and test ACE Toolkit flow"]
    D --> E["5. Build and checksum BAR"]
    E --> F["6. Install / verify App Connect Operator"]
    F --> G["7. Create credentials and configuration"]
    G --> H["8. Apply IntegrationRuntime"]
    H --> I["9. Validate pods, MQ connectivity, and messages"]
    I --> J["10. Monitor, support, and rehearse rollback"]
```

---

## 1. Prepare Kubernetes

### 1.1 Confirm cluster access

```bash
# Display the active Kubernetes context.
kubectl config current-context

# Display client and cluster API versions.
kubectl version

# Display the nodes and their status.
kubectl get nodes -o wide
```

**Why these commands matter:** they help ensure you are connected to the intended cluster and can see its nodes before creating production resources.

### 1.2 Create the runtime namespace

```bash
# Create a dedicated namespace for the ACE production runtime.
kubectl create namespace ace-prod

# Confirm that the namespace exists.
kubectl get namespace ace-prod
```

If the namespace already exists, inspect it rather than attempting to recreate it.

### 1.3 Create the IBM entitlement pull secret

Use the registry hostname and secret name specified by IBM for your installation. The following is a common IBM Container Registry pattern; verify it against your release's instructions.

```bash
# Read the entitlement key without displaying it on screen.
read -s IBM_ENTITLEMENT_KEY
echo

# Create the image-pull secret in the ACE runtime namespace.
kubectl create secret docker-registry ibm-entitlement-key \
  --docker-server=cp.icr.io \
  --docker-username=cp \
  --docker-password="$IBM_ENTITLEMENT_KEY" \
  --namespace=ace-prod

# Remove the key from the current shell variable.
unset IBM_ENTITLEMENT_KEY

# Confirm the secret object exists (this does not print its secret value).
kubectl get secret ibm-entitlement-key -n ace-prod
```

Do not paste the entitlement key into shell history, a ticket, a README, or a Git repository. For production automation, use your approved secret manager and CI/CD credential mechanism.

---

## 2. Prepare IBM MQ

Ask the MQ administrator to provision or confirm the following:

- Queue manager: `QM.ORDERS.01`
- Listener: approved host and port (example port `1414`)
- Server-connection channel: `ACE.ORDERS.SVRCONN`
- Input queue: `ORDERS.IN`
- Success queue: `ORDERS.PROCESSED`
- Application-error queue: `ORDERS.ERROR`
- Backout queue: `ORDERS.BACKOUT`
- Queue-manager DLQ and its handling, where required
- Dedicated ACE application identity with least-privilege authorities
- CHLAUTH, CONNAUTH, TLS, certificate validation, and firewall rules

### Illustrative MQSC example

The following is a **lab-oriented illustration**, not a complete production security configuration. Have the MQ administrator review and adapt it.

```mqsc
* Create the backout queue before referencing it from the input queue.
DEFINE QLOCAL('ORDERS.BACKOUT') REPLACE

* Create the application queues.
DEFINE QLOCAL('ORDERS.IN') REPLACE
DEFINE QLOCAL('ORDERS.PROCESSED') REPLACE
DEFINE QLOCAL('ORDERS.ERROR') REPLACE

* Configure the input queue's backout threshold and backout queue.
ALTER QLOCAL('ORDERS.IN') BOTHRESH(5) BOQNAME('ORDERS.BACKOUT')

* Define an example listener.
DEFINE LISTENER('ACE.LISTENER') TRPTYPE(TCP) PORT(1414) CONTROL(QMGR)
START LISTENER('ACE.LISTENER')

* Define a dedicated application channel.
DEFINE CHANNEL('ACE.ORDERS.SVRCONN') CHLTYPE(SVRCONN) TRPTYPE(TCP)
```

> [!CAUTION]
> A channel definition alone does not secure MQ. Production must include approved channel authentication, connection authentication, TLS/certificate policy, least-privilege queue and channel authorities, network allow-listing, and monitoring. Never use a privileged MQ administrator account as the ACE application identity.

### MQ operational checks

Run these from an authorised MQ administration environment:

```mqsc
DISPLAY QMSTATUS
DISPLAY LISTENER(*) ALL
DISPLAY LSSTATUS(*) ALL
DISPLAY CHANNEL('ACE.ORDERS.SVRCONN') ALL
DISPLAY CHSTATUS('ACE.ORDERS.SVRCONN') ALL
DISPLAY QLOCAL('ORDERS.IN') CURDEPTH BOTHRESH BOQNAME
DISPLAY QSTATUS('ORDERS.IN') TYPE(QUEUE) ALL
```

The exact command availability and output depend on MQ version and administrative permissions.

---

## 3. Build the ACE Toolkit flow

### 3.1 Create the application and flow

In IBM App Connect Enterprise Toolkit:

1. Start Toolkit and select the intended workspace.
2. Create an **Application** named `OrderIntakeApp`.
3. Create a **Message Flow** named `OrderIntakeFlow`.
4. Add an `MQInput` node, a `Compute` node, and an `MQOutput` node.
5. Connect the normal path: `MQInput → Compute → MQOutput`.
6. Create a policy project named `MQPolicies`.
7. Create an `MQEndpoint` policy named `MQ_ORDERS_PROD`.
8. Configure error handling and test the flow with representative messages.

### 3.2 Configure MQInput

Example design values (replace with your MQ team's approved values):

| Property | Example value |
|---|---|
| Node name | `ReadIncomingOrder` |
| Queue name | `ORDERS.IN` |
| Queue manager | `QM.ORDERS.01` |
| Connection | MQ client connection |
| Host | `mq-orders.prod.example.net` |
| Listener port | `1414` |
| Channel | `ACE.ORDERS.SVRCONN` |
| Message domain | `JSON` |
| Transaction mode | `Yes` |
| Policy | `{MQPolicies}:MQ_ORDERS_PROD` |
| Security identity | `ACE_ORDERS_MQ_ID` |
| TLS | Configure according to approved PKI design |

The precise property labels and policy override behaviour can vary by Toolkit/ACE fix pack. Confirm the final node properties in the version you use.

### 3.3 Configure the MQEndpoint policy

In the `MQPolicies` policy project, create an `MQEndpoint` policy and configure the approved:

- Connection type (client).
- Queue manager name.
- MQ host and listener port.
- SVRCONN channel.
- Security identity.
- TLS and certificate-related properties, if required.

Reference the policy from the MQ node. Keep environment-specific connection settings out of hard-coded ESQL.

### 3.4 Example ESQL transformation

The following example demonstrates basic required-field checks and output construction. Treat it as a teaching starting point: add schema validation, amount/currency checks, item validation, business rules, and robust error mapping before production use.

```esql
CREATE COMPUTE MODULE OrderIntakeFlow_ValidateAndTransformOrder
  CREATE FUNCTION Main() RETURNS BOOLEAN
  BEGIN
    -- Preserve message-level properties such as CCSID and encoding.
    SET OutputRoot.Properties = InputRoot.Properties;

    -- Validate required business identifiers.
    IF COALESCE(InputRoot.JSON.Data.orderId, '') = '' THEN
      THROW USER EXCEPTION
        CATALOG 'BIPmsgs'
        MESSAGE 2951
        VALUES('Required field orderId is missing');
    END IF;

    IF COALESCE(InputRoot.JSON.Data.customerId, '') = '' THEN
      THROW USER EXCEPTION
        CATALOG 'BIPmsgs'
        MESSAGE 2951
        VALUES('Required field customerId is missing');
    END IF;

    -- Construct the outgoing JSON document.
    SET OutputRoot.JSON.Data.orderId = InputRoot.JSON.Data.orderId;
    SET OutputRoot.JSON.Data.customerId = InputRoot.JSON.Data.customerId;
    SET OutputRoot.JSON.Data.amount = InputRoot.JSON.Data.amount;
    SET OutputRoot.JSON.Data.currency = InputRoot.JSON.Data.currency;
    SET OutputRoot.JSON.Data.items = InputRoot.JSON.Data.items;

    -- Add integration-layer metadata.
    SET OutputRoot.JSON.Data.processingStatus = 'ACCEPTED';
    SET OutputRoot.JSON.Data.sourceSystem = 'ACE_ORDER_INTAKE';
    SET OutputRoot.JSON.Data.receivedAt = CURRENT_TIMESTAMP;

    -- Preserve the incoming MQ message ID as the correlation ID.
    SET OutputRoot.MQMD.CorrelId = InputRoot.MQMD.MsgId;

    RETURN TRUE;
  END;
END MODULE;
```

**Implementation checks before release**

- Confirm the JSON parser/domain and input message structure.
- Validate all mandatory fields and data types.
- Define behaviour for malformed JSON and unexpected payloads.
- Decide whether and how to propagate MQMD fields.
- Confirm the error path and transaction behaviour using real test messages.
- Compile and execute the ESQL in your installed Toolkit/runtime version.

### 3.5 Configure MQOutput

| Property | Example |
|---|---|
| Node name | `WriteProcessedOrder` |
| Destination queue | `ORDERS.PROCESSED` |
| Connection | Same approved MQ endpoint policy or appropriate destination policy |
| Transaction mode | `Automatic` |

### 3.6 Design error handling

A handled application error route can use a second Compute node and an MQOutput node to write a diagnostic message to `ORDERS.ERROR`.

Example error Compute ESQL:

```esql
CREATE COMPUTE MODULE OrderIntakeFlow_BuildOrderError
  CREATE FUNCTION Main() RETURNS BOOLEAN
  BEGIN
    -- Preserve message properties needed by the output parser.
    SET OutputRoot.Properties = InputRoot.Properties;

    -- Create a compact diagnostic JSON document.
    SET OutputRoot.JSON.Data.errorCode = 'ORDER_PROCESSING_FAILED';
    SET OutputRoot.JSON.Data.flowName = 'OrderIntakeFlow';
    SET OutputRoot.JSON.Data.failedAt = CURRENT_TIMESTAMP;

    -- Include the business key only when it exists.
    IF EXISTS(InputRoot.JSON.Data.orderId[]) THEN
      SET OutputRoot.JSON.Data.orderId = InputRoot.JSON.Data.orderId;
    END IF;

    -- Preserve the original MQ message ID as a binary correlation ID.
    SET OutputRoot.MQMD.CorrelId = InputRoot.MQMD.MsgId;

    RETURN TRUE;
  END;
END MODULE;
```

Wire and test the relevant `Catch`/`Failure` terminals deliberately. Ensure the error output itself is reliable; if error handling fails, the transaction may roll back and the original message may be redelivered. Configure poison-message and backout handling separately from ordinary business validation errors.

---

## 4. Configure MQ connectivity and credentials

### 4.1 Define the security identity

The MQEndpoint policy refers to the security identity `ACE_ORDERS_MQ_ID`. Supply its credentials using the ACE-supported `setdbparms` mechanism.

Illustrative `setdbparms.txt` content:

```text
mq::ACE_ORDERS_MQ_ID MQ_ORDERS_APP_USER REPLACE_WITH_SECRET_PASSWORD
```

Protect the file:

```bash
# Restrict access to the file containing credentials.
chmod 600 setdbparms.txt
```

Do not use the example password. Inject the real value through an approved secure process.

### 4.2 Create the Kubernetes Configuration resource

A typical IntegrationRuntime configuration resource uses `spec.type: setdbparms`. The Dashboard may display a related file label such as `setdbparms.txt`; check the exact Operator/API documentation for the installed release.

Example shape:

```yaml
apiVersion: appconnect.ibm.com/v1beta1
kind: Configuration
metadata:
  name: orders-mq-credentials
  namespace: ace-prod
spec:
  type: setdbparms
  data: "BASE64_ENCODED_SETDBPARMS_FILE_CONTENT"
```

Generate the Base64 content locally when preparing the manifest:

```bash
# Encode the file as one line for the YAML data field.
base64 < setdbparms.txt | tr -d '\n'
```

**Security note:** Base64 is encoding, not encryption. Prefer your organisation's approved secret-management workflow and restrict access to the resulting Kubernetes resource. Do not commit a manifest containing encoded credentials to a public or unrestricted repository.

TLS certificate and trust configuration must follow the exact ACE/Operator release instructions and your PKI team's requirements.

---

## 5. Build and publish the BAR

In ACE Toolkit:

1. Open the BAR editor (the menu/view name may differ by Toolkit version).
2. Create a BAR file, for example `OrderIntakeApp_1.0.0+build.42.bar`.
3. Add `OrderIntakeApp` and the required `MQPolicies` policy project/assets.
4. Build the BAR and resolve all build errors.
5. Test the artifact in a non-production runtime.
6. Publish it to the approved artifact repository.
7. Record the artifact version and checksum.

```bash
# Generate a SHA-256 checksum for release traceability.
shasum -a 256 OrderIntakeApp_1.0.0+build.42.bar
```

### Release promotion model

```mermaid
flowchart LR
    BAR["One immutable BAR"] --> DEV["DEV"]
    DEV --> TEST["TEST"]
    TEST --> UAT["UAT"]
    UAT --> APPROVAL["Production approval"]
    APPROVAL --> PROD["PROD"]
    CFG["Environment-specific policies<br/>credentials and TLS"] -. supplied per environment .-> DEV
    CFG -.-> TEST
    CFG -.-> UAT
    CFG -.-> PROD
```

Promote the **same tested BAR** across environments. Keep environment-specific connection details and secrets in controlled configuration, not in separately rebuilt application binaries.

---

## 6. Install and verify the IBM App Connect Operator

Install the Operator using the IBM-supported method for your cluster and release (for example, the IBM-provided Helm chart or the platform's Operator lifecycle tooling).

A Helm command may look like the following **template**; replace chart version, repository alias, installation scope, and values with the exact IBM instructions for your release:

```bash
helm install ibm-appconnect ibm-helm/ibm-appconnect-operator \
  --namespace ace-operator \
  --create-namespace \
  --version CHART_VERSION \
  --set namespace=ace-operator
```

Do not copy this template unchanged. Installation options and values differ between Operator releases and installation scopes.

### Verify the Operator

```bash
# Confirm the Helm release, if installed with Helm.
helm list -n ace-operator

# Check Operator pods.
kubectl get pods -n ace-operator

# Inspect recent namespace events.
kubectl get events -n ace-operator --sort-by=.lastTimestamp
```

If the Operator is installed in another namespace or cluster-wide, adjust the commands accordingly. Check the Operator logs and the installed CRDs before creating an IntegrationRuntime.

---

## 7. Deploy the IntegrationRuntime

### 7.1 Confirm the installed custom-resource API

```bash
# Confirm that the IntegrationRuntime CRD is installed.
kubectl get crd integrationruntimes.appconnect.ibm.com

# Inspect the Configuration CRD as well.
kubectl get crd configurations.appconnect.ibm.com
```

Use the installed CRD and matching IBM reference to confirm required fields and allowed values.

### 7.2 Example IntegrationRuntime manifest

This is an illustrative template. Replace the BAR URL, license values, version, resources, and configuration references. Pin an exact supported runtime version for controlled production releases where required by your release process.

```yaml
apiVersion: appconnect.ibm.com/v1beta1
kind: IntegrationRuntime
metadata:
  name: order-intake-prod
  namespace: ace-prod
spec:
  license:
    accept: true
    license: "YOUR_APPROVED_IBM_LICENSE_ID"
    use: "AppConnectEnterpriseProduction"
  version: "12.0"
  replicas: 2
  logFormat: json
  barURL:
    - "YOUR_IMMUTABLE_PROD_BAR_URL"
  configurations:
    - orders-mq-credentials
  template:
    spec:
      containers:
        - name: runtime
          resources:
            requests:
              cpu: "500m"
              memory: "1Gi"
            limits:
              cpu: "2"
              memory: "2Gi"
```

**Important manifest notes**

- `version: "12.0"` is an example channel-style value, not a substitute for checking the exact supported runtime version and pinning policy.
- The license identifier and `use` value must match your IBM entitlement and the license category supported by the installed Operator.
- `replicas: 2` and the resource values are illustrative; size using representative load tests and operational requirements.
- `barURL` must be reachable by the runtime using the authentication method supported by your release.
- Add all required configuration resources, including MQ credentials and TLS-related resources, using the exact names and types expected by your design.
- The `IntegrationRuntime` is an IBM custom resource reconciled by the Operator; it is not a generic Deployment manifest.

### 7.3 Validate and apply resources

Apply configuration resources before the IntegrationRuntime that references them.

```bash
# Validate the configuration manifest against the live API server.
kubectl apply --dry-run=server -f orders-mq-configuration.yaml

# Validate the IntegrationRuntime manifest.
kubectl apply --dry-run=server -f order-intake-runtime.yaml

# Apply configuration first.
kubectl apply -f orders-mq-configuration.yaml

# Create or update the ACE runtime custom resource.
kubectl apply -f order-intake-runtime.yaml
```

Watch the custom resource and pods:

```bash
# Watch IntegrationRuntime status.
kubectl get integrationruntime order-intake-prod -n ace-prod -w

# In another terminal, watch runtime pods.
kubectl get pods -n ace-prod -w
```

---

## ✅ Validate the deployment

Deployment is not complete merely because the YAML was accepted. Confirm runtime readiness, MQ connectivity, message movement, and failure handling.

### Kubernetes verification

```bash
# List IntegrationRuntime resources.
kubectl get integrationruntime -n ace-prod

# Inspect the runtime custom resource and its events.
kubectl describe integrationruntime order-intake-prod -n ace-prod

# List pods and their node placement.
kubectl get pods -n ace-prod -o wide

# Inspect services created by the Operator, if relevant to your solution.
kubectl get services -n ace-prod

# Review namespace events.
kubectl get events -n ace-prod --sort-by=.lastTimestamp

# Review runtime logs (replace the pod name).
kubectl logs -n ace-prod <ace-pod-name> --all-containers=true
```

### End-to-end test plan

- [ ] Put a valid JSON order on `ORDERS.IN`.
- [ ] Confirm the ACE runtime consumes the message.
- [ ] Confirm the transformed message appears on `ORDERS.PROCESSED`.
- [ ] Put a message with a missing required field on `ORDERS.IN`.
- [ ] Confirm the configured error path behaves as designed.
- [ ] Simulate MQ unavailability in a non-production environment.
- [ ] Test invalid credentials and TLS trust failures safely in non-production.
- [ ] Verify backout threshold and poison-message behaviour.
- [ ] Confirm duplicate/replay handling and business idempotency.
- [ ] Confirm logs, metrics, alerts, and operational dashboards.

### Example input message

```json
{
  "orderId": "ORD-100045",
  "customerId": "CUST-70021",
  "amount": 2499.50,
  "currency": "INR",
  "items": [
    {
      "itemId": "ITEM-01",
      "quantity": 2
    }
  ]
}
```

### Expected success output (illustrative)

```json
{
  "orderId": "ORD-100045",
  "customerId": "CUST-70021",
  "amount": 2499.50,
  "currency": "INR",
  "items": [
    {
      "itemId": "ITEM-01",
      "quantity": 2
    }
  ],
  "processingStatus": "ACCEPTED",
  "sourceSystem": "ACE_ORDER_INTAKE",
  "receivedAt": "runtime-generated-timestamp"
}
```

The timestamp shown above is a placeholder. The actual value and formatting depend on the runtime and serialization configuration.

## 🔐 Transactions and reliability

The example design uses:

- `MQInput` transaction mode: `Yes`
- `MQOutput` transaction mode: `Automatic`

The intent is for the input get and output put to participate in the active MQ transaction where the topology and node configuration support it. Verify the transaction semantics for your installed ACE version and MQ topology.

Do not assume one transaction automatically covers unrelated databases, multiple queue managers, REST services, or other non-transactional systems.

Production design should address:

- **At-least-once/redelivery behaviour:** a message may be processed again after rollback or failure.
- **Idempotency:** use a stable business key (for example, `orderId`) to prevent duplicate business side effects.
- **Ordering:** multiple runtime replicas can process messages concurrently; define whether ordering is required and how it is preserved.
- **Poison messages:** define backout thresholds, backout queue ownership, alerting, and controlled replay.
- **Error route failure:** decide what happens if writing to `ORDERS.ERROR` also fails.
- **Downstream side effects:** a Kubernetes rollback does not undo messages or actions already committed by an earlier application version.

## 📈 Monitoring and operations

Monitor both the Kubernetes runtime and the MQ messaging platform.

| Area | What to monitor |
|---|---|
| Runtime health | IntegrationRuntime readiness, pod readiness, restarts |
| Compute resources | CPU, memory, throttling, OOM kills |
| MQ connectivity | Channel status, connection failures, TLS/authentication errors |
| Queue health | Current depth, oldest message age, input/output rates |
| Error handling | `ORDERS.ERROR`, backout queue, DLQ depth |
| Flow performance | Throughput, processing latency, failure rate |
| Release health | BAR version/checksum, deployment history, configuration revision |

Set alert thresholds with service owners based on normal traffic and agreed service-level objectives. Avoid relying on queue depth alone; message age and processing rate are also important.

## 🧯 Troubleshooting

| Symptom | Likely area | First checks |
|---|---|---|
| `ImagePullBackOff` | Registry authentication/access | Entitlement secret, image reference, namespace, network access |
| IntegrationRuntime not Ready | Operator/runtime configuration | CR events, Operator logs, BAR URL, license, runtime version |
| MQ connection failure | Network or endpoint configuration | DNS, firewall, listener, host/port, channel, TLS trust |
| MQ reason code `2035` | MQ authorization | Application identity, CHLAUTH, CONNAUTH, queue/channel authorities |
| Input queue depth keeps growing | Consumer not processing | Pod readiness, flow errors, channel status, throughput, resources |
| Messages move to backout queue | Repeated failure | Backout threshold, BOQ name, poison-message cause |
| Duplicate business processing | Retry/idempotency | Transaction boundary, redelivery, business key, downstream commit |
| BAR cannot be retrieved | Artifact access | BAR URL, repository availability, credentials/auth configuration |

### Useful diagnostic commands

```bash
# Check runtime custom-resource status.
kubectl get integrationruntime -n ace-prod

# Inspect runtime details and events.
kubectl describe integrationruntime order-intake-prod -n ace-prod

# Check pods and restarts.
kubectl get pods -n ace-prod

# Review recent namespace events.
kubectl get events -n ace-prod --sort-by=.lastTimestamp

# Review logs from a selected ACE pod.
kubectl logs -n ace-prod <ace-pod-name> --all-containers=true

# Check CPU and memory (requires metrics-server or a compatible metrics API).
kubectl top pods -n ace-prod
```

Collect timestamps, message identifiers, relevant ACE logs, MQ reason codes, and Kubernetes events when escalating. Do not attach credentials, private keys, or unredacted sensitive payloads to tickets.

## ↩️ Rollback strategy

Use the deployment system approved by your organisation to restore the previous known-good `IntegrationRuntime` configuration and BAR reference.

Recommended sequence:

1. Identify the last known-good BAR version and its checksum.
2. Retrieve the corresponding approved runtime manifest and configuration revision.
3. Review MQ message state and any downstream side effects from the failed release.
4. Apply the previous known-good configuration through the normal release process.
5. Verify IntegrationRuntime readiness and MQ connectivity.
6. Run controlled test messages and check output/error queues.
7. Reconcile duplicates, in-flight messages, and business records with the owning teams.
8. Record the incident, root cause, and corrective action.

> [!WARNING]
> Do not assume `kubectl rollout undo` is the correct rollback method for Operator-managed IntegrationRuntime resources. Do not purge production queues as a rollback shortcut. A deployment rollback cannot reverse business transactions already committed.

## ☑️ Production readiness checklist

<details>
<summary><strong>Expand the release gate checklist</strong></summary>

### Platform and compatibility
- [ ] ACE, Operator, and Kubernetes versions are a supported combination.
- [ ] Required CRDs are installed and match the manifests.
- [ ] Namespace, RBAC, resource quotas, and network rules are approved.
- [ ] IBM license and image entitlement are valid.

### Application and artifact
- [ ] ESQL compiles and is tested in the target ACE version.
- [ ] Valid, invalid, malformed, duplicate, and edge-case messages are tested.
- [ ] BAR is immutable, versioned, tested, and checksummed.
- [ ] The same BAR is promoted across environments.
- [ ] Configuration is externalized from the application artifact.

### MQ and security
- [ ] Dedicated least-privilege MQ application identity is used.
- [ ] CHLAUTH and CONNAUTH are enabled and reviewed.
- [ ] TLS and certificate validation are configured where required.
- [ ] Firewall/network allow-listing is approved.
- [ ] No secrets are committed to Git or embedded in the BAR.
- [ ] Backout and DLQ policies are documented.

### Reliability and operations
- [ ] Transaction and rollback behaviour are tested.
- [ ] Idempotency, ordering, retry, and replay are designed.
- [ ] Replica count and resource limits are load-tested.
- [ ] Logs, metrics, dashboards, and alerts are operational.
- [ ] Runbooks, escalation contacts, and ownership are documented.
- [ ] Deployment and rollback have been rehearsed in a non-production environment.

</details>

## ⚡ Quick command reference

| Task | Command |
|---|---|
| Current cluster context | `kubectl config current-context` |
| List nodes | `kubectl get nodes -o wide` |
| Create namespace | `kubectl create namespace ace-prod` |
| List runtime resources | `kubectl get integrationruntime -n ace-prod` |
| Describe runtime | `kubectl describe integrationruntime order-intake-prod -n ace-prod` |
| List pods | `kubectl get pods -n ace-prod -o wide` |
| View namespace events | `kubectl get events -n ace-prod --sort-by=.lastTimestamp` |
| View ACE pod logs | `kubectl logs -n ace-prod <ace-pod-name> --all-containers=true` |
| View pod resource usage | `kubectl top pods -n ace-prod` |

## 📖 Official documentation

Always use documentation that matches the exact product release deployed.

- [IBM App Connect Enterprise documentation](https://www.ibm.com/docs/en/app-connect)
- [IBM App Connect 12.0 documentation](https://www.ibm.com/docs/en/app-connect/12.0)
- [IBM MQ documentation](https://www.ibm.com/docs/en/ibm-mq)
- [Kubernetes documentation](https://kubernetes.io/docs/)
- [Helm documentation](https://helm.sh/docs/)

## 📝 Disclaimer

All application names, queue names, hostnames, credentials, URLs, versions, license values, and resource allocations in this README are examples. Replace them with approved values for your environment. Validate ESQL in your installed Toolkit, custom-resource fields against the installed Operator CRDs, and all security settings with the relevant platform, MQ, and security teams. Test the full solution in a non-production environment before production release.

---

<div align="center">

**Built as a practical reference for IBM ACE 12 + IBM MQ + Kubernetes integration delivery.**

<sub>Review version compatibility • Secure every connection • Test failure paths • Promote immutable artifacts</sub>

</div>
