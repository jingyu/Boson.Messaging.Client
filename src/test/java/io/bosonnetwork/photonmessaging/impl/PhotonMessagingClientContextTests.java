/*
 * Copyright (c) 2026 -      bosonnetwork.io
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package io.bosonnetwork.photonmessaging.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.internal.ContextInternal;
import io.vertx.mqtt.MqttServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import io.vertx.junit5.VertxExtension;

import io.bosonnetwork.Id;
import io.bosonnetwork.crypto.Signature;
import io.bosonnetwork.photonmessaging.Configuration;
import io.bosonnetwork.photonmessaging.ConnectionListener;
import io.bosonnetwork.photonmessaging.exceptions.ConnectionException;
import io.bosonnetwork.photonmessaging.impl.database.SqliteDatabase;
import io.bosonnetwork.vertx.VertxContext;

@ExtendWith(VertxExtension.class)
class PhotonMessagingClientContextTests {
	@TempDir Path directory;

	private static <T> T await(Future<T> future) throws Exception {
		return future.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
	}

	private static <T> T await(CompletableFuture<T> future) throws Exception {
		return future.get(10, TimeUnit.SECONDS);
	}

	private static long timerField(PhotonMessagingClient client, String name) throws Exception {
		Field field = PhotonMessagingClient.class.getDeclaredField(name);
		field.setAccessible(true);
		return field.getLong(client);
	}

	private static void setTimerField(PhotonMessagingClient client, String name, long value) throws Exception {
		Field field = PhotonMessagingClient.class.getDeclaredField(name);
		field.setAccessible(true);
		field.setLong(client, value);
	}

	private static MqttServer startAcceptingServer(Vertx vertx, AtomicInteger connects) throws Exception {
		return await(MqttServer.create(vertx).endpointHandler(endpoint -> {
			connects.incrementAndGet();
			endpoint.subscribeHandler(subscription -> endpoint.subscribeAcknowledge(subscription.messageId(),
					subscription.topicSubscriptions().stream()
							.map(topic -> topic.qualityOfService())
							.collect(Collectors.toList())));
			endpoint.unsubscribeHandler(subscription -> endpoint.unsubscribeAcknowledge(subscription.messageId()));
			endpoint.accept(false);
		}).listen(0, "127.0.0.1"));
	}

	@Test
	void startAndStopHonorDuplicatedCallerContextAndUseDedicatedRootContext(Vertx vertx) throws Exception {
		AtomicInteger connects = new AtomicInteger();
		MqttServer server = startAcceptingServer(vertx, connects);
		AtomicReference<Context> openContext = new AtomicReference<>();
		AtomicReference<Context> revisionContext = new AtomicReference<>();
		SqliteDatabase store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("ctx.db"), 1) {
			@Override
			public Future<Integer> open(Vertx v) {
				openContext.set(Vertx.currentContext());
				return super.open(v);
			}

			@Override
			public Future<Integer> getContactsRevision() {
				revisionContext.set(Vertx.currentContext());
				return super.getContactsRevision();
			}
		};

		Configuration config = Configuration.builder()
				.userKey(Signature.KeyPair.random())
				.deviceKey(Signature.KeyPair.random())
				.servicePeerId(Id.of(Signature.KeyPair.random().publicKey().bytes()))
				.serviceEndpoint("mqtt://127.0.0.1:" + server.actualPort())
				.dataDir(directory)
				.store(store)
				.build();

		PhotonMessagingClient client = new PhotonMessagingClient(vertx, null, config);
		ContextInternal clientCtx = assertInstanceOf(ContextInternal.class, client.vertxContext());
		assertTrue(clientCtx.isEventLoopContext());
		assertFalse(clientCtx.isDuplicate());

		ContextInternal callerDup = ((ContextInternal) vertx.getOrCreateContext()).duplicate();
		ContextInternal listenerCtx = ((ContextInternal) vertx.getOrCreateContext()).duplicate();
		assertNotSame(clientCtx, callerDup);

		CompletableFuture<Context> connectedCtx = new CompletableFuture<>();
		CompletableFuture<Context> disconnectedCtx = new CompletableFuture<>();
		CompletableFuture<Void> registered = new CompletableFuture<>();
		listenerCtx.runOnContext(v -> {
			client.addConnectionListener(new ConnectionListener() {
				@Override
				public void onConnecting() {
				}

				@Override
				public void onConnected() {
					connectedCtx.complete(Vertx.currentContext());
				}

				@Override
				public void onDisconnected() {
					disconnectedCtx.complete(Vertx.currentContext());
				}

				@Override
				public void onContactSynced() {
				}
			});
			registered.complete(null);
		});
		await(registered);

		try {
			CompletableFuture<Context> startCompletedOn = new CompletableFuture<>();
			callerDup.runOnContext(v -> client.start().whenComplete((res, err) -> {
				if (err != null)
					startCompletedOn.completeExceptionally(err);
				else
					startCompletedOn.complete(Vertx.currentContext());
			}));

			assertSame(callerDup, await(startCompletedOn));
			assertSame(clientCtx, openContext.get());
			assertSame(clientCtx, revisionContext.get());
			assertSame(listenerCtx, await(connectedCtx));
			assertTrue(client.isRunning());
			assertTrue(client.isConnected());

			// Idempotent second start() is a no-op
			await(client.start());
			assertEquals(1, connects.get());

			CompletableFuture<Context> stopCompletedOn = new CompletableFuture<>();
			callerDup.runOnContext(v -> client.stop().whenComplete((res, err) -> {
				if (err != null)
					stopCompletedOn.completeExceptionally(err);
				else
					stopCompletedOn.complete(Vertx.currentContext());
			}));

			assertSame(callerDup, await(stopCompletedOn));
			assertSame(listenerCtx, await(disconnectedCtx));
			assertFalse(client.isRunning());
			assertFalse(client.isConnected());

			// Idempotent second stop() is a no-op
			await(client.stop());
		} finally {
			await(client.stop());
			await(server.close());
		}
	}

	@Test
	void stopCancelsReconnectAndPeriodicTimers(Vertx vertx) throws Exception {
		MqttServer server = await(MqttServer.create(vertx)
				.endpointHandler(endpoint -> endpoint.reject(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE_5))
				.listen(0, "127.0.0.1"));
		SqliteDatabase store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("reconnect-timers.db"), 1);
		Configuration config = Configuration.builder()
				.userKey(Signature.KeyPair.random())
				.deviceKey(Signature.KeyPair.random())
				.servicePeerId(Id.of(Signature.KeyPair.random().publicKey().bytes()))
				.serviceEndpoint("mqtt://127.0.0.1:" + server.actualPort())
				.dataDir(directory)
				.store(store)
				.build();

		PhotonMessagingClient client = new PhotonMessagingClient(vertx, null, config);
		try {
			await(client.start());

			long reconnectId = timerField(client, "reconnectTimer");
			long periodicId = timerField(client, "periodicTimer");
			assertTrue(reconnectId >= 0L);
			assertTrue(periodicId >= 0L);

			await(client.stop());

			assertEquals(-1L, timerField(client, "reconnectTimer"));
			assertEquals(-1L, timerField(client, "periodicTimer"));
			assertEquals(-1L, timerField(client, "readinessWatchdogTimer"));
			// Returning false confirms Vert.x already cancelled both timers during stop().
			assertFalse(vertx.cancelTimer(reconnectId));
			assertFalse(vertx.cancelTimer(periodicId));
		} finally {
			await(client.stop());
			await(server.close());
		}
	}

	@Test
	void stopCancelsTimerWithIdZero() throws Exception {
		Vertx freshVertx = Vertx.vertx();
		try {
			SqliteDatabase store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("timer0.db"), 1);
			Configuration config = Configuration.builder()
					.userKey(Signature.KeyPair.random())
					.deviceKey(Signature.KeyPair.random())
					.servicePeerId(Id.of(Signature.KeyPair.random().publicKey().bytes()))
					.serviceEndpoint("mqtt://127.0.0.1:1883")
					.dataDir(directory)
					.store(store)
					.build();

			PhotonMessagingClient client = new PhotonMessagingClient(freshVertx, null, config);
			VertxContext clientCtx = VertxContext.of(client.vertxContext());

			long reconnectId = clientCtx.setTimer(60_000L, tid -> {});
			long periodicId = clientCtx.setPeriodic(60_000L, tid -> {});
			long watchdogId = clientCtx.setTimer(60_000L, tid -> {});
			assertEquals(0L, reconnectId, "Expected first timer on fresh Vertx to have ID 0");

			await(clientCtx.call(() -> {
				setTimerField(client, "reconnectTimer", reconnectId);
				setTimerField(client, "periodicTimer", periodicId);
				setTimerField(client, "readinessWatchdogTimer", watchdogId);
				return clientCtx.succeededFuture();
			}));

			await(client.stopInternal());

			assertEquals(-1L, timerField(client, "reconnectTimer"));
			assertEquals(-1L, timerField(client, "periodicTimer"));
			assertEquals(-1L, timerField(client, "readinessWatchdogTimer"));
			assertFalse(freshVertx.cancelTimer(reconnectId));
			assertFalse(freshVertx.cancelTimer(periodicId));
			assertFalse(freshVertx.cancelTimer(watchdogId));
		} finally {
			await(freshVertx.close());
		}
	}

	@Test
	void stopCancelsReadinessWatchdogTimer(Vertx vertx) throws Exception {
		AtomicInteger connects = new AtomicInteger();
		MqttServer server = startAcceptingServer(vertx, connects);
		SqliteDatabase store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("watchdog.db"), 1);
		Configuration config = Configuration.builder()
				.userKey(Signature.KeyPair.random())
				.deviceKey(Signature.KeyPair.random())
				.servicePeerId(Id.of(Signature.KeyPair.random().publicKey().bytes()))
				.serviceEndpoint("mqtt://127.0.0.1:" + server.actualPort())
				.dataDir(directory)
				.store(store)
				.build();

		PhotonMessagingClient client = new PhotonMessagingClient(vertx, null, config);
		try {
			await(client.start());
			long watchdogId = timerField(client, "readinessWatchdogTimer");
			long periodicId = timerField(client, "periodicTimer");
			assertNotEquals(-1L, watchdogId);
			assertNotEquals(-1L, periodicId);

			await(client.stop());

			assertEquals(-1L, timerField(client, "readinessWatchdogTimer"));
			assertEquals(-1L, timerField(client, "periodicTimer"));
			assertFalse(vertx.cancelTimer(watchdogId));
			assertFalse(vertx.cancelTimer(periodicId));
		} finally {
			await(client.stop());
			await(server.close());
		}
	}

	@Test
	void stopWhileConnectIsPendingPreventsLateConnectAndAllowsRestart(Vertx vertx) throws Exception {
		AtomicInteger connects = new AtomicInteger();
		MqttServer server = startAcceptingServer(vertx, connects);
		AtomicInteger revisionCalls = new AtomicInteger();
		Promise<Integer> firstRevision = Promise.promise();
		CompletableFuture<Void> firstRevisionStarted = new CompletableFuture<>();

		SqliteDatabase store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("pending-connect.db"), 1) {
			@Override
			public Future<Integer> getContactsRevision() {
				if (revisionCalls.incrementAndGet() == 1) {
					firstRevisionStarted.complete(null);
					return firstRevision.future();
				}
				return super.getContactsRevision();
			}
		};

		Configuration config = Configuration.builder()
				.userKey(Signature.KeyPair.random())
				.deviceKey(Signature.KeyPair.random())
				.servicePeerId(Id.of(Signature.KeyPair.random().publicKey().bytes()))
				.serviceEndpoint("mqtt://127.0.0.1:" + server.actualPort())
				.dataDir(directory)
				.store(store)
				.build();

		PhotonMessagingClient client = new PhotonMessagingClient(vertx, null, config);
		CompletableFuture<Void> connected = new CompletableFuture<>();
		client.addConnectionListener(new ConnectionListener() {
			@Override
			public void onConnecting() {
			}

			@Override
			public void onConnected() {
				connected.complete(null);
			}

			@Override
			public void onDisconnected() {
			}

			@Override
			public void onContactSynced() {
			}
		});

		try {
			CompletableFuture<Void> firstStart = client.start();
			await(firstRevisionStarted);

			// Stop while repository.getContactsRevision() is still pending inside connect()
			await(client.stop());
			assertFalse(client.isRunning());

			// Complete the stale revision lookup from a foreign thread; it must not open a connection or arm timers
			CompletableFuture.runAsync(() -> firstRevision.complete(0)).join();
			await(firstStart);
			assertEquals(0, connects.get());
			assertEquals(-1L, timerField(client, "periodicTimer"));
			assertEquals(-1L, timerField(client, "readinessWatchdogTimer"));

			// Restart cleanly on the same client instance
			await(client.start());
			await(connected);
			assertTrue(client.isRunning());
			assertTrue(client.isConnected());
			assertEquals(1, connects.get());
			assertNotEquals(-1L, timerField(client, "periodicTimer"));

			await(client.stop());
			assertFalse(client.isRunning());
		} finally {
			await(client.stop());
			await(server.close());
		}
	}

	@Test
	void terminalConnectionFailureClosesRepositoryWithoutOnDisconnectedAndAllowsRestart(Vertx vertx) throws Exception {
		AtomicInteger attempt = new AtomicInteger();
		MqttServer server = await(MqttServer.create(vertx).endpointHandler(endpoint -> {
			if (attempt.incrementAndGet() == 1) {
				endpoint.reject(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD);
				return;
			}
			endpoint.subscribeHandler(subscription -> endpoint.subscribeAcknowledge(subscription.messageId(),
					subscription.topicSubscriptions().stream()
							.map(topic -> topic.qualityOfService())
							.collect(Collectors.toList())));
			endpoint.unsubscribeHandler(subscription -> endpoint.unsubscribeAcknowledge(subscription.messageId()));
			endpoint.accept(false);
		}).listen(0, "127.0.0.1"));

		AtomicInteger openCount = new AtomicInteger();
		AtomicInteger closeCount = new AtomicInteger();
		SqliteDatabase store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("terminal.db"), 1) {
			@Override
			public Future<Integer> open(Vertx v) {
				openCount.incrementAndGet();
				return super.open(v);
			}

			@Override
			public Future<Void> close() {
				closeCount.incrementAndGet();
				return super.close();
			}
		};

		Configuration config = Configuration.builder()
				.userKey(Signature.KeyPair.random())
				.deviceKey(Signature.KeyPair.random())
				.servicePeerId(Id.of(Signature.KeyPair.random().publicKey().bytes()))
				.serviceEndpoint("mqtt://127.0.0.1:" + server.actualPort())
				.dataDir(directory)
				.store(store)
				.build();

		PhotonMessagingClient client = new PhotonMessagingClient(vertx, null, config);
		AtomicInteger connectedCount = new AtomicInteger();
		AtomicInteger disconnectedCount = new AtomicInteger();
		CompletableFuture<Void> connected = new CompletableFuture<>();
		client.addConnectionListener(new ConnectionListener() {
			@Override
			public void onConnecting() {
			}

			@Override
			public void onConnected() {
				connectedCount.incrementAndGet();
				connected.complete(null);
			}

			@Override
			public void onDisconnected() {
				disconnectedCount.incrementAndGet();
			}

			@Override
			public void onContactSynced() {
			}
		});

		try {
			ExecutionException err = assertThrows(ExecutionException.class, () -> await(client.start()));
			ConnectionException ce = assertInstanceOf(ConnectionException.class, err.getCause());
			assertEquals(ConnectionException.Reason.INVALID_CREDENTIALS, ce.reason());
			assertFalse(client.isRunning());
			assertEquals(1, openCount.get());
			assertEquals(1, closeCount.get());
			assertEquals(0, disconnectedCount.get());
			assertEquals(-1L, timerField(client, "periodicTimer"));
			assertEquals(-1L, timerField(client, "reconnectTimer"));
			assertEquals(-1L, timerField(client, "readinessWatchdogTimer"));

			// Restart on the same client instance succeeds
			await(client.start());
			await(connected);
			assertTrue(client.isRunning());
			assertEquals(2, openCount.get());
			assertEquals(1, connectedCount.get());

			await(client.stop());
			assertFalse(client.isRunning());
			assertEquals(2, closeCount.get());
			assertEquals(1, disconnectedCount.get());
		} finally {
			await(client.stop());
			await(server.close());
		}
	}
}
