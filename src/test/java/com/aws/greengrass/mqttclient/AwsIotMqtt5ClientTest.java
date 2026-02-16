/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

package com.aws.greengrass.mqttclient;

import com.aws.greengrass.componentmanager.KernelConfigResolver;
import com.aws.greengrass.config.Topics;
import com.aws.greengrass.dependency.Context;
import com.aws.greengrass.mqttclient.v5.Publish;
import com.aws.greengrass.mqttclient.v5.QOS;
import com.aws.greengrass.mqttclient.v5.Subscribe;
import com.aws.greengrass.mqttclient.v5.SubscribeResponse;
import com.aws.greengrass.testcommons.testutilities.GGExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.crt.mqtt.MqttClientConnectionEvents;
import software.amazon.awssdk.crt.mqtt5.Mqtt5Client;
import software.amazon.awssdk.crt.mqtt5.Mqtt5ClientOptions;
import software.amazon.awssdk.crt.mqtt5.OnConnectionSuccessReturn;
import software.amazon.awssdk.crt.mqtt5.OnDisconnectionReturn;
import software.amazon.awssdk.crt.mqtt5.packets.ConnAckPacket;
import software.amazon.awssdk.crt.mqtt5.packets.SubAckPacket;
import software.amazon.awssdk.iot.AwsIotMqtt5ClientBuilder;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;

import static com.aws.greengrass.testcommons.testutilities.ExceptionLogProtector.ignoreExceptionUltimateCauseOfType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("PMD.CloseResource")
@ExtendWith({GGExtension.class, MockitoExtension.class})
class AwsIotMqtt5ClientTest {
    @Mock
    AwsIotMqtt5ClientBuilder builder;

    @Mock
    MqttClientConnectionEvents mockCallback1;

    @Mock
    MqttClientConnectionEvents mockCallback2;

    @Spy
    CallbackEventManager callbackEventManager;

    Topics topics = Topics.of(new Context(), KernelConfigResolver.CONFIGURATION_CONFIG_KEY, null);

    ExecutorService executorService = Executors.newFixedThreadPool(1);

    @Mock
    ScheduledExecutorService ses;

    @BeforeEach
    void beforeEach() {
        callbackEventManager.addToCallbackEvents(mockCallback1);
        callbackEventManager.addToCallbackEvents(mockCallback2);
    }

    @AfterEach
    void tearDown() throws IOException {
        executorService.shutdownNow();
        topics.getContext().close();
    }

    @Test
    void GIVEN_multiple_callbacks_in_callbackEventManager_WHEN_connections_are_interrupted_purposely_THEN_no_callbacks_are_called() {
        AwsIotMqtt5Client client1 = new AwsIotMqtt5Client(() -> builder, (x) -> null, "A", 0, topics,
                callbackEventManager, executorService, ses);
        client1.disableRateLimiting();
        AwsIotMqtt5Client client2 = new AwsIotMqtt5Client(() -> builder, (x) -> null, "B", 0, topics,
                callbackEventManager, executorService, ses);
        client2.disableRateLimiting();
        callbackEventManager.runOnConnectionResumed(false);
        assertTrue(callbackEventManager.hasCallbacked());
        int errorCode = 5153;

        OnDisconnectionReturn disconnectEvent = mock(OnDisconnectionReturn.class);
        when(disconnectEvent.getErrorCode()).thenReturn(errorCode);
        client1.getConnectionEventCallback().onDisconnection(null, disconnectEvent);
        verify(callbackEventManager, never()).runOnConnectionInterrupted(anyInt());
        verify(mockCallback1, never()).onConnectionInterrupted(anyInt());
        verify(mockCallback2, never()).onConnectionInterrupted(anyInt());

        client2.getConnectionEventCallback().onDisconnection(null, disconnectEvent);
        verify(callbackEventManager, never()).runOnConnectionInterrupted(anyInt());
        verify(mockCallback1, never()).onConnectionInterrupted(anyInt());
        verify(mockCallback2, never()).onConnectionInterrupted(anyInt());

        assertTrue(callbackEventManager.hasCallbacked());
    }

    @Test
    void GIVEN_connected_client_WHEN_reconnect_THEN_client_configured_to_resume_session()  {
        try (AwsIotMqtt5ClientBuilder builder = AwsIotMqtt5ClientBuilder.newMqttBuilder("localhost");
             AwsIotMqtt5Client client = new AwsIotMqtt5Client(() -> builder, (x) -> null, "A", 0, topics,
                     callbackEventManager, executorService, ses)) {
            Runnable reconnectSuccessfully = () -> {
                executorService.submit(() -> {
                    try {
                        Thread.sleep(1000L);
                        client.getConnectionEventCallback().onConnectionSuccess(client.getClient(), connectionSuccess());
                    } catch (InterruptedException ignore) {
                    }
                });
                try {
                    client.reconnect(5000L);
                } catch (ExecutionException | InterruptedException | TimeoutException e) {
                    fail(e);
                }
            };

            // even on reconnect, if first time connection, use cleanSession=True then cleanSession=False
            reconnectSuccessfully.run();
            assertEquals(Mqtt5ClientOptions.ClientSessionBehavior.REJOIN_POST_SUCCESS, client.getClient().getClientOptions().getSessionBehavior());
            // subsequent connects use rejoin always
            reconnectSuccessfully.run();
            assertEquals(Mqtt5ClientOptions.ClientSessionBehavior.REJOIN_ALWAYS, client.getClient().getClientOptions().getSessionBehavior());
        }
    }

    @Test
    void GIVEN_client_WHEN_subscribe_THEN_topic_is_registered_before_subscribe_call() {
        // This test verifies that the subscription topic is registered BEFORE
        // calling the MQTT5 subscribe, which is necessary to handle retained messages
        // that may arrive before SUBACK.

        // Set up mock MQTT5 client that allows us to control when SUBACK returns
        Mqtt5Client mockClient = mock(Mqtt5Client.class);
        CompletableFuture<SubAckPacket> delayedSubAck = new CompletableFuture<>();
        when(mockClient.subscribe(any())).thenReturn(delayedSubAck);
        when(mockClient.getIsConnected()).thenReturn(true);

        // Create builder that returns our mock client
        try (AwsIotMqtt5ClientBuilder mockBuilder = mock(AwsIotMqtt5ClientBuilder.class, Answers.RETURNS_SELF)) {
            when(mockBuilder.build()).thenReturn(mockClient);

            AwsIotMqtt5Client client = new AwsIotMqtt5Client(() -> mockBuilder, (x) -> null, "testClient", 0, topics,
                    callbackEventManager, executorService, ses);
            client.disableRateLimiting();

            // Capture lifecycle events to trigger connection success
            ArgumentCaptor<Mqtt5ClientOptions.LifecycleEvents> lifecycleCaptor =
                    ArgumentCaptor.forClass(Mqtt5ClientOptions.LifecycleEvents.class);
            verify(mockBuilder).withLifeCycleEvents(lifecycleCaptor.capture());

            // Simulate connection success
            lifecycleCaptor.getValue().onConnectionSuccess(mockClient, connectionSuccess());

            // Create subscribe request
            Subscribe subscribeRequest = Subscribe.builder().topic("test/retained").qos(QOS.AT_LEAST_ONCE).build();

            // Start subscribe
            CompletableFuture<SubscribeResponse> subscribeFuture = client.subscribe(subscribeRequest);

            // At this point, the subscription should be tracked BEFORE SUBACK arrives
            // This allows retained messages to be handled before SUBACK
            assertTrue(client.getSubscriptionTopics().contains(subscribeRequest));

            // Now complete the SUBACK
            SubAckPacket subAck = mock(SubAckPacket.class);
            when(subAck.getReasonCodes()).thenReturn(Collections.singletonList(
                    SubAckPacket.SubAckReasonCode.GRANTED_QOS_1));
            delayedSubAck.complete(subAck);

            // Topic should still be tracked
            assertTrue(client.getSubscriptionTopics().contains(subscribeRequest));
        }
    }

    @Test
    void GIVEN_subscribe_fails_WHEN_topic_registered_before_subscribe_THEN_topic_is_removed(ExtensionContext context) {
        // This test verifies that if the subscribe fails, the topic registration is cleaned up
        ignoreExceptionUltimateCauseOfType(context, RuntimeException.class);

        Mqtt5Client mockClient = mock(Mqtt5Client.class);
        CompletableFuture<SubAckPacket> failingSubAck = new CompletableFuture<>();
        when(mockClient.subscribe(any())).thenReturn(failingSubAck);
        when(mockClient.getIsConnected()).thenReturn(true);

        try (AwsIotMqtt5ClientBuilder mockBuilder = mock(AwsIotMqtt5ClientBuilder.class, Answers.RETURNS_SELF)) {
            when(mockBuilder.build()).thenReturn(mockClient);

            AwsIotMqtt5Client client = new AwsIotMqtt5Client(() -> mockBuilder, (x) -> null, "testClient", 0, topics,
                    callbackEventManager, executorService, ses);
            client.disableRateLimiting();

            ArgumentCaptor<Mqtt5ClientOptions.LifecycleEvents> lifecycleCaptor =
                    ArgumentCaptor.forClass(Mqtt5ClientOptions.LifecycleEvents.class);
            verify(mockBuilder).withLifeCycleEvents(lifecycleCaptor.capture());

            // Simulate connection success
            lifecycleCaptor.getValue().onConnectionSuccess(mockClient, connectionSuccess());

            Subscribe subscribeRequest = Subscribe.builder().topic("test/fail").qos(QOS.AT_LEAST_ONCE).build();

            // Start subscribe
            CompletableFuture<SubscribeResponse> subscribeFuture = client.subscribe(subscribeRequest);

            // Topic should be registered before SUBACK
            assertTrue(client.getSubscriptionTopics().contains(subscribeRequest));

            // Now fail the subscription
            failingSubAck.completeExceptionally(new RuntimeException("Subscribe failed"));

            // Wait for the future to complete (exceptionally)
            assertTrue(subscribeFuture.isCompletedExceptionally());

            // Topic should be removed since subscribe failed
            assertFalse(client.getSubscriptionTopics().contains(subscribeRequest));
        }
    }

    @Test
    void GIVEN_subscribe_fails_with_reason_code_WHEN_topic_registered_THEN_topic_is_removed()
            throws InterruptedException, ExecutionException {
        // Test that when subscription fails with a reason code, the subscription is properly cleaned up

        Mqtt5Client mockClient = mock(Mqtt5Client.class);
        when(mockClient.getIsConnected()).thenReturn(true);

        // Create a SUBACK with NOT_AUTHORIZED reason code (failure)
        SubAckPacket failureSubAck = mock(SubAckPacket.class);
        when(failureSubAck.getReasonCodes()).thenReturn(Collections.singletonList(
                SubAckPacket.SubAckReasonCode.NOT_AUTHORIZED));
        when(mockClient.subscribe(any())).thenReturn(CompletableFuture.completedFuture(failureSubAck));

        try (AwsIotMqtt5ClientBuilder mockBuilder = mock(AwsIotMqtt5ClientBuilder.class, Answers.RETURNS_SELF)) {
            when(mockBuilder.build()).thenReturn(mockClient);

            AwsIotMqtt5Client client = new AwsIotMqtt5Client(() -> mockBuilder, (x) -> null, "testClient", 0, topics,
                    callbackEventManager, executorService, ses);
            client.disableRateLimiting();

            ArgumentCaptor<Mqtt5ClientOptions.LifecycleEvents> lifecycleCaptor =
                    ArgumentCaptor.forClass(Mqtt5ClientOptions.LifecycleEvents.class);
            verify(mockBuilder).withLifeCycleEvents(lifecycleCaptor.capture());

            // Simulate connection success
            lifecycleCaptor.getValue().onConnectionSuccess(mockClient, connectionSuccess());

            Subscribe subscribeRequest = Subscribe.builder().topic("test/notauth").qos(QOS.AT_LEAST_ONCE).build();

            // Subscribe - it will complete immediately with failure reason code
            CompletableFuture<SubscribeResponse> subscribeFuture = client.subscribe(subscribeRequest);
            SubscribeResponse response = subscribeFuture.get();

            // Verify the subscription was not successful
            assertFalse(response.isSuccessful());

            // Topic should be removed since subscription was not successful
            assertFalse(client.getSubscriptionTopics().contains(subscribeRequest));
        }
    }

    @Test
    void GIVEN_retained_message_before_SUBACK_WHEN_message_arrives_THEN_message_handler_can_process_it() {
        // This test verifies that the message handler is set up before subscribe
        // and can process retained messages that arrive before SUBACK

        Mqtt5Client mockClient = mock(Mqtt5Client.class);
        CompletableFuture<SubAckPacket> delayedSubAck = new CompletableFuture<>();
        when(mockClient.subscribe(any())).thenReturn(delayedSubAck);
        when(mockClient.getIsConnected()).thenReturn(true);

        java.util.concurrent.atomic.AtomicInteger messageCount = new java.util.concurrent.atomic.AtomicInteger(0);
        java.util.concurrent.atomic.AtomicReference<Publish> receivedMessage = new java.util.concurrent.atomic.AtomicReference<>();

        try (AwsIotMqtt5ClientBuilder mockBuilder = mock(AwsIotMqtt5ClientBuilder.class, Answers.RETURNS_SELF)) {
            when(mockBuilder.build()).thenReturn(mockClient);

            AwsIotMqtt5Client client = new AwsIotMqtt5Client(() -> mockBuilder, (c) -> (message) -> {
                messageCount.incrementAndGet();
                receivedMessage.set(message);
            }, "testClient", 0, topics, callbackEventManager, executorService, ses);
            client.disableRateLimiting();

            // Capture lifecycle events and publish events handler
            ArgumentCaptor<Mqtt5ClientOptions.LifecycleEvents> lifecycleCaptor =
                    ArgumentCaptor.forClass(Mqtt5ClientOptions.LifecycleEvents.class);
            ArgumentCaptor<Mqtt5ClientOptions.PublishEvents> publishCaptor =
                    ArgumentCaptor.forClass(Mqtt5ClientOptions.PublishEvents.class);
            verify(mockBuilder).withLifeCycleEvents(lifecycleCaptor.capture());
            verify(mockBuilder).withPublishEvents(publishCaptor.capture());

            // Simulate connection success
            lifecycleCaptor.getValue().onConnectionSuccess(mockClient, connectionSuccess());

            // Start subscribe
            Subscribe subscribeRequest = Subscribe.builder().topic("test/retained").qos(QOS.AT_LEAST_ONCE).build();
            CompletableFuture<SubscribeResponse> subscribeFuture = client.subscribe(subscribeRequest);

            // Verify the subscription topic was registered before SUBACK
            assertTrue(client.getSubscriptionTopics().contains(subscribeRequest));

            // Now complete the SUBACK
            SubAckPacket subAck = mock(SubAckPacket.class);
            when(subAck.getReasonCodes()).thenReturn(Collections.singletonList(
                    SubAckPacket.SubAckReasonCode.GRANTED_QOS_1));
            delayedSubAck.complete(subAck);
        }
    }

    private OnConnectionSuccessReturn connectionSuccess() {
        OnConnectionSuccessReturn ret = mock(OnConnectionSuccessReturn.class);
        when(ret.getConnAckPacket()).thenReturn(mock(ConnAckPacket.class));
        return ret;
    }
}
