/*
 * Copyright (c) 2025, WSO2 LLC. (http://www.wso2.org).
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.aws.redshiftdata;

import io.ballerina.lib.aws.ClientConfigUtils;
import io.ballerina.lib.aws.EndpointConfigUtils;
import io.ballerina.lib.aws.auth.ProviderFactory;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BArray;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.api.values.BTypedesc;
import software.amazon.awssdk.services.redshiftdata.RedshiftDataClient;
import software.amazon.awssdk.services.redshiftdata.RedshiftDataClientBuilder;
import software.amazon.awssdk.services.redshiftdata.model.BatchExecuteStatementRequest;
import software.amazon.awssdk.services.redshiftdata.model.BatchExecuteStatementResponse;
import software.amazon.awssdk.services.redshiftdata.model.DescribeStatementRequest;
import software.amazon.awssdk.services.redshiftdata.model.DescribeStatementResponse;
import software.amazon.awssdk.services.redshiftdata.model.ExecuteStatementRequest;
import software.amazon.awssdk.services.redshiftdata.model.ExecuteStatementResponse;
import software.amazon.awssdk.services.redshiftdata.model.GetStatementResultRequest;
import software.amazon.awssdk.services.redshiftdata.model.GetStatementResultResponse;

import java.util.Objects;

/**
 * Representation of {@link RedshiftDataClient} with
 * utility methods to invoke as inter-op functions.
 */
public class NativeClientAdaptor {
    static final String NATIVE_CLIENT = "nativeClient";
    private static final String NATIVE_DB_ACCESS_CONFIG = "nativeDbAccessConfig";

    private NativeClientAdaptor() {
    }

    public static Object init(BObject bClient, BMap<BString, Object> bConnectionConfig) {
        ConnectionConfig connectionConfig = null;
        try {
            connectionConfig = new ConnectionConfig(bConnectionConfig);
            RedshiftDataClient nativeClient = buildRedshiftDataClient(connectionConfig);
            bClient.addNativeData(NATIVE_CLIENT, nativeClient);
            bClient.addNativeData(NATIVE_DB_ACCESS_CONFIG, connectionConfig.dbAccessConfig());
        } catch (Exception e) {
            releaseProvider(connectionConfig, e);
            String errorMsg = String.format("Error occurred while initializing the Redshift client: %s",
                    Objects.requireNonNullElse(e.getMessage(), "Unknown error"));
            return CommonUtils.createError(errorMsg, e);
        }
        return null;
    }

    static RedshiftDataClient buildRedshiftDataClient(ConnectionConfig connectionConfig) {
        RedshiftDataClientBuilder builder = RedshiftDataClient.builder()
                .region(connectionConfig.region())
                .credentialsProvider(connectionConfig.credentialsProvider());
        EndpointConfigUtils.applyEndpointConfig(builder, connectionConfig.endpointConfig());
        ClientConfigUtils.applyClientConfig(builder, connectionConfig.settings());
        return builder.build();
    }

    /**
     * Releases the credentials provider of a configuration whose client could not be
     * built, recording any failure to do so on the originating exception.
     */
    private static void releaseProvider(ConnectionConfig connectionConfig, Exception failure) {
        if (connectionConfig == null) {
            return;
        }
        try {
            ProviderFactory.closeProvider(connectionConfig.credentialsProvider());
        } catch (Exception closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    @SuppressWarnings("unchecked")
    public static Object execute(Environment env, BObject bClient, BObject bSqlStatement,
                                 BMap<BString, Object> bExecutionConfig) {
        RedshiftDataClient nativeClient = (RedshiftDataClient) bClient.getNativeData(NATIVE_CLIENT);
        Object initLevelDbAccessConfig = bClient.getNativeData(NATIVE_DB_ACCESS_CONFIG);
        return env.yieldAndRun(() -> {
            try {
                ExecuteStatementRequest executeRequest = CommonUtils.getNativeExecuteRequest(
                        bSqlStatement, bExecutionConfig, initLevelDbAccessConfig);
                ExecuteStatementResponse executionResponse = nativeClient
                        .executeStatement(executeRequest);
                return CommonUtils.getExecutionResponse(executionResponse);
            } catch (Exception e) {
                String errorMsg = String.format("Error occurred while executing the execute: %s",
                        Objects.requireNonNullElse(e.getMessage(), "Unknown error"));
                return CommonUtils.createError(errorMsg, e);
            }
        });
    }

    @SuppressWarnings("unchecked")
    public static Object batchExecute(Environment env, BObject bClient, BArray bSqlStatements,
                                      BMap<BString, Object> bExecutionConfig) {
        RedshiftDataClient nativeClient = (RedshiftDataClient) bClient.getNativeData(NATIVE_CLIENT);
        Object initLevelDbAccessConfig = bClient.getNativeData(NATIVE_DB_ACCESS_CONFIG);
        return env.yieldAndRun(() -> {
            try {
                BatchExecuteStatementRequest batchExecuteStatementRequest = CommonUtils
                        .getNativeBatchExecuteRequest(
                                bSqlStatements, bExecutionConfig, initLevelDbAccessConfig);
                BatchExecuteStatementResponse batchExecutionResponse = nativeClient
                        .batchExecuteStatement(batchExecuteStatementRequest);
                return CommonUtils.getBatchExecutionResponse(batchExecutionResponse);
            } catch (Exception e) {
                String errorMsg = String.format("Error occurred while executing the batchExecute: %s",
                        Objects.requireNonNullElse(e.getMessage(), "Unknown error"));
                return CommonUtils.createError(errorMsg, e);
            }
        });
    }

    @SuppressWarnings("unchecked")
    public static Object describe(Environment env, BObject bClient, BString bStatementId) {
        RedshiftDataClient nativeClient = (RedshiftDataClient) bClient.getNativeData(NATIVE_CLIENT);
        String statementId = bStatementId.getValue();
        return env.yieldAndRun(() -> {
            try {
                DescribeStatementResponse describeStatementResponse = nativeClient.describeStatement(
                        DescribeStatementRequest.builder().id(statementId).build());
                return CommonUtils.getDescriptionResponse(describeStatementResponse);
            } catch (Exception e) {
                String errorMsg = String.format("Error occurred while executing the describe: %s",
                        Objects.requireNonNullElse(e.getMessage(), "Unknown error"));
                return CommonUtils.createError(errorMsg, e);
            }
        });
    }

    public static Object getResultAsStream(Environment env, BObject bClient, BString bStatementId,
                                           BTypedesc recordType) {
        RedshiftDataClient nativeClient = (RedshiftDataClient) bClient.getNativeData(NATIVE_CLIENT);
        String statementId = bStatementId.getValue();
        return env.yieldAndRun(() -> {
            try {
                GetStatementResultResponse nativeResultResponse = nativeClient
                        .getStatementResult(GetStatementResultRequest.builder().id(statementId).build());
                return QueryResultProcessor.getRecordStream(nativeClient,
                        statementId, nativeResultResponse, recordType);
            } catch (Exception e) {
                String errorMsg = String.format("Error occurred while executing the getResultAsStream: %s",
                        Objects.requireNonNullElse(e.getMessage(), "Unknown error"));
                return CommonUtils.createError(errorMsg, e);
            }
        });
    }

    public static Object close(BObject bClient) {
        RedshiftDataClient nativeClient = (RedshiftDataClient) bClient.getNativeData(NATIVE_CLIENT);
        try {
            nativeClient.close();
        } catch (Exception e) {
            String errorMsg = String.format("Error occurred while closing the Redshift client: %s",
                    Objects.requireNonNullElse(e.getMessage(), "Unknown error"));
            return CommonUtils.createError(errorMsg, e);
        }
        return null;
    }
}
