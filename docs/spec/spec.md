# Specification: Ballerina `aws.redshiftdata` Connector

_Authors_: @ayeshLK \
_Reviewers_: @ThisaruGuruge @chathushkaayash \
_Created_: 2025/02/27 \
_Updated_: 2026/12/11 \
_Edition_: Swan Lake 

## Introduction

This is the specification for the `aws.redshiftdata` connector of [Ballerina language](https://ballerina.io/), which provides the functionality to execute database operations on an AWS Redshift cluster or an AWS Redshift Serverless work group using an HTTP API.

The `aws.redshiftdata` connector specification has evolved and may continue to evolve in the future. The released versions of the specification can be found under the relevant GitHub tag.

If you have any feedback or suggestions about the connector, start a discussion via a [GitHub issue](https://github.com/ballerina-platform/ballerina-standard-library/issues) or in the [Discord server](https://discord.gg/ballerinalang). Based on the outcome of the discussion, the specification and implementation can be updated. Community feedback is always welcome. Any accepted proposal which affects the specification is stored under `/stdlib/proposals` in the [Ballerina spec repository](https://github.com/ballerina-platform/ballerina-spec). Proposals under discussion can be found as a Github issue in the [Ballerina spec repository](https://github.com/ballerina-platform/ballerina-spec).

The conforming implementation of the specification is released to Ballerina Central. Any deviation from the specification is considered a bug.

## Contents

1. [Overview](#1-overview)
2. [Client](#1-client)
    * 2.1. [Configurations](#21-configurations)
    * 2.2. [Initialization](#22-initialization)
    * 2.3. [Execution configurations](#23-execution-configurations)
    * 2.4. [Functions](#24-functions)
3. [Example usage](#3-example-usage)

## 1. Overview

Amazon Redshift is a fully managed, high-performance data warehouse service from AWS, designed for efficient analysis of large datasets with seamless scalability. It provides two primary APIs for executing database operations:  

1. **JDBC-Based API** – A traditional, stateful connection method that requires managing persistent database connections, making it suitable for applications requiring low-latency, high-throughput queries.  
2. **Redshift Data API** – A  stateless API that eliminates the need for managing persistent connections. It allows executing SQL commands over HTTPS and can be used with both **Redshift clusters** and **Redshift Serverless workgroups**.  

This specification outlines the implementation of a client API for connecting to an **AWS Redshift cluster** or an **AWS Redshift Serverless workgroup** using the **Redshift Data API**.

## 2. Client

The `redshiftdata:Client` object represents an AWS Redshift Data API client.

### 2.1. Configurations

- `ConnectionConfig` record represents the connection configuration related to AWS Redshift Data API, including the shared `aws:ClientConfig` client settings.

```ballerina
public type ConnectionConfig record {|
    # Authentication configuration: any standard credential source supported by AWS
    auth:AuthConfig auth;
    # AWS region: an `aws:Region` enum member or a plain region string
    aws:Region|string region;
    # Optional endpoint options: FIPS/dualstack variants, or a custom endpoint override
    aws:EndpointConfig endpoint?;
    # The database access configurations for the Redshift Data API 
    # which can be overridden in the individual `execute` and `batchExecute` requests
    Cluster|WorkGroup dbAccessConfig?;
    # Shared client settings: proxy, secureSocket, timeout, retryConfig and poolConfig
    *aws:ClientConfig;
|};
```

The `proxy`, `secureSocket`, `timeout`, `retryConfig` and `poolConfig` settings come from the shared `aws:ClientConfig` record and are all optional. They apply to the Redshift Data client and, when `auth` is an `auth:AssumeRoleConfig`, `auth:WebIdentityConfig` or `auth:SsoAuthConfig`, to the STS/SSO calls made by the credential provider. With `auth:DEFAULT_CREDENTIALS`, the SDK's default credential chain makes its own calls without these settings. Invalid values are returned as a `redshiftdata:Error` at initialization. See the [`ballerinax/aws` specification](https://github.com/ballerina-platform/module-ballerinax-aws/blob/master/docs/spec/spec.md) for details. Requires Ballerina Swan Lake Update 13 (2201.13.0) or later.

Authentication, region, and endpoint resolution are provided by the shared [`ballerinax/aws`](https://central.ballerina.io/ballerinax/aws/latest) package, so the connector behaves identically to the other AWS connectors in this area.

- `auth:AuthConfig` is the union of every credential source standardized across the AWS
connectors. Credentials are resolved per request through the AWS SDK provider chain, so
expiring temporary credentials are refreshed automatically.

```ballerina
public type AuthConfig StaticAuthConfig|ProfileAuthConfig|AssumeRoleConfig|WebIdentityConfig|SsoAuthConfig|ProcessAuthConfig|DEFAULT_CREDENTIALS;
```

| Member | Credential source |
|---|---|
| `auth:StaticAuthConfig` | Static access key/secret, optionally with a session token |
| `auth:ProfileAuthConfig` | A named profile in a local AWS credentials file |
| `auth:AssumeRoleConfig` | Temporary credentials from an STS assume-role call |
| `auth:WebIdentityConfig` | A web identity (OIDC) token exchanged for a role |
| `auth:SsoAuthConfig` | An IAM Identity Center (SSO) session |
| `auth:ProcessAuthConfig` | An external `credential_process` command |
| `auth:DEFAULT_CREDENTIALS` | The AWS default credential provider chain |

- `aws:Region` enumerates the AWS regions known to the bundled SDK. A plain region string is
also accepted, for regions newer than the enum.

- `aws:EndpointConfig` selects a FIPS or dualstack endpoint variant, or overrides the endpoint
entirely (e.g. LocalStack, VPC interface endpoints).

```ballerina
public type EndpointConfig record {|
    # Use the FIPS 140-validated endpoint variant
    boolean fips = false;
    # Use the dualstack (IPv4/IPv6) endpoint variant
    boolean dualstack = false;
    # Full endpoint URL override; when set, all other options are ignored
    string customEndpoint?;
|};
```

- `Cluster` record represents the configuration details required for connecting to an Amazon Redshift cluster.

```ballerina
public type Cluster record {|
    # The cluster identifier 
    string id;
    # The name of the database
    string database;
    # The database user name
    string dbUser?;
    # The name or ARN of the secret that enables access to the database
    string secretArn?;
    # The number of seconds to keep the session alive after the query finishes
    int sessionKeepAliveSeconds?;
|};
```

- `WorkGroup` record represents the configuration details required for connecting to an Amazon Redshift serverless workgroup

```ballerina
public type WorkGroup record {|
    # The serverless workgroup name or Amazon Resource Name (ARN)
    string name;
    # The name of the database
    string database;
    # The name or ARN of the secret that enables access to the database
    string secretArn?;
    # The number of seconds to keep the session alive after the query finishes
    int sessionKeepAliveSeconds?;
|};
```

### 2.2. Initialization

- A `redshiftdata:Client` can be initialized by providing the `redshiftdata:ConnectionConfig`.

```ballerina
# Initialize AWS Redshift Data API client.
# ```
# redshiftdata:Client redshiftdata = check new ({
#    auth: {
#        accessKeyId: "<aws-access-key>",
#        secretAccessKey: "<aws-secret-key>"
#    },
#    region: aws:US_EAST_2,
#    dbAccessConfig: {
#        id: "<cluster-id>",
#        database: "<database-name>",
#        dbUser: "<db-user>"
#    }
# });
# ```
#
# + connectionConfig - The Redshift Data API client configurations
# If a `dbAccessConfig` is provided, it will be used for the statement executions and it can be overridden 
# using the `dbAccessConfig` at the API level
# + return - The `redshiftdata:Client` or a `redshiftdata:Error` if the initialization fails
public isolated function init(*redshiftdata:ConnectionConfig connectionConfig) returns redshiftdata:Error?;
```

### 2.3. Execution configurations

- When executing a SQL statement on AWS redshift, the developer could provide additiona configurations which 
is related to the query execution. The `ExecutionConfig` record represents the additional configuration which 
could be used when executing a single SQL statement or a SQL statement batch.

```ballerina
public type ExecutionConfig record {|
    # The database access configurations for the Redshift Data
    Cluster|WorkGroup|SessionId dbAccessConfig?;
    # A unique, case-sensitive identifier that you provide to ensure the idempotency of the request
    string clientToken?;
    # The name of the SQL statement
    string statementName?;
    # Flag which indicates to send an event after the SQL statement execution to 
    # an event bus instance running in Amazon EventBridge
    boolean withEvent?;
|};
```

### 2.4. Functions

- To run a SQL statement on AWS Redshift instance, `execute` function can be used.

```ballerina
# Runs an SQL statement, which can be data manipulation language (DML) or data definition language (DDL).
# ```
# redshiftdata:ExecutionResponse response = check redshiftdata->execute(`SELECT * FROM Users`);
# ```
#
# + statement - The SQL statement to be executed
# + executionConfig - The configurations related to the execution of the statement
# + return - The `redshiftdata:ExecutionResponse` or a `redshiftdata:Error` if the execution fails
remote isolated function execute(sql:ParameterizedQuery statement, *redshiftdata:ExecutionConfig executionConfig) returns redshiftdata:ExecutionResponse|redshiftdata:Error;
```

- To run multiple SQL statements on AWS Redshift instance, `batchExecute` function can be used.

```ballerina
# Runs one or more SQL statements, which can be data manipulation language (DML) or data definition language (DDL). 
# The batch size should not exceed 40.
# ```
# redshiftdata:ExecutionResponse response = check redshiftdata->batchExecute([`<statement>`, `<statement>`]);
# ```
#
# + statements - The SQL statements to be executed
# + executionConfig - The configurations related to the execution of the statements
# + return - The `redshiftdata:ExecutionResponse` or a `redshiftdata:Error` if the execution fails
remote isolated function batchExecute(sql:ParameterizedQuery[] statements, *redshiftdata:ExecutionConfig executionConfig) 
returns redshiftdata:ExecutionResponse|redshiftdata:Error;
```

- To retrieve the results for a previously executed SQL statement, `getResultAsStream` function can be used.

```ballerina
# Retrieves the results for a previously executed SQL statement.
# ```
# stream<User, Error?> response = check redshiftdata->getResultAsStream("<statement-id>");
# ```
#
# + statementId - The identifier of the SQL statement
# + rowTypes - The typedesc of the record to which the result needs to be returned
# + return - Stream of records in the type of rowTypes or a `redshiftdata:Error` if the retrieval fails
remote isolated function getResultAsStream(redshiftdata:StatementId statementId, typedesc<record {}> rowTypes = <>) returns stream<rowTypes, redshiftdata:Error?>|redshiftdata:Error;
```

- To retrieve the execution status for a previously executed SQL statement, `describe` function can be used.

```ballerina
# Retrieves the execution status for a previously executed SQL statement.
# ```
# redshiftdata:DescriptionResponse response = check redshiftdata->describe("<statement-id>");
# ```
#
# + statementId - The identifier of the SQL statement
# + return - The `redshiftdata:DescriptionResponse` or a `redshiftdata:Error` if the execution fails
remote isolated function describe(redshiftdata:StatementId statementId) returns redshiftdata:DescriptionResponse|redshiftdata:Error;
```

- To gracefully close the AWS Redshift Data API client resources, `close` function can be used.

```ballerina
# Gracefully closes AWS Redshift Data API client resources.
# ```
# check redshiftdata.close();
# ```
#
# + return - A `redshiftdata:Error` if there is an error while closing the client resources or else nil
public isolated function close() returns redshiftdata:Error?;
```

## 3. Example usage

### 3.1. Executing a single SQL statement

```ballerina
// Execute the SQL statement
redshiftdata:ExecutionResponse statementResponse = check redshiftData->execute(`SELECT * FROM Users`);
string statementId = statementResponse.statementId;

// Check the execution state by calling the `describe` function
redshiftdata:DescriptionResponse statementResult = check redshiftData->describe(statementId);

// If the statement execution is completed, retrieve the results
if statementResult.status is redshiftdata:FINISHED {
    stream<User, redshiftdata:Error?> userStream = check redshiftData->getResultAsStream(statementId);
}
```

### 3.2. Executing a batch of SQL statements

```ballerina
User[] users = [
    {userId: 1, username: "Alice", email: "alice@gmail.com", age: 25},
    {userId: 2, username: "Bob", email: "bob@gmail.com", age: 30}
];

sql:ParameterizedQuery[] insertStatements = from var row in users
        select `INSERT INTO Users (user_id, username, email, age) VALUES
            (${row.userId}, ${row.username}, ${row.email}, ${row.age})`;

// Execute the SQL statement batch
redshiftdata:ExecutionResponse statementBatchResponse = check redshiftData->batchExecute(insertStatements);
string statementId = statementBatchResponse.statementId;

// Check the execution state by calling the `describe` function
redshiftdata:DescriptionResponse statementBatchResult = check redshiftData->describe(statementId);

if statementBatchResult.status is redshiftdata:FINISHED {
    // implement custom logic here
}
```
