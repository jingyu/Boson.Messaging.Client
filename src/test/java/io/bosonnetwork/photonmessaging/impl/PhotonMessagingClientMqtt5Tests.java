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
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

package io.bosonnetwork.photonmessaging.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mqtt.MqttEndpoint;
import io.vertx.mqtt.MqttServer;
import io.vertx.mqtt.messages.MqttPublishMessage;
import io.vertx.mqtt.messages.codes.MqttPubAckReasonCode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import io.vertx.junit5.VertxExtension;

import io.bosonnetwork.CryptoContext;
import io.bosonnetwork.Id;
import io.bosonnetwork.crypto.CryptoIdentity;
import io.bosonnetwork.crypto.Signature;
import io.bosonnetwork.photonmessaging.Configuration;
import io.bosonnetwork.photonmessaging.ConnectionListener;
import io.bosonnetwork.photonmessaging.Contact;
import io.bosonnetwork.photonmessaging.DeliveryStatus;
import io.bosonnetwork.photonmessaging.FriendRequest;
import io.bosonnetwork.photonmessaging.Message;
import io.bosonnetwork.photonmessaging.MessagingStore;
import io.bosonnetwork.photonmessaging.exceptions.ConnectionException;
import io.bosonnetwork.photonmessaging.exceptions.MessagingException;
import io.bosonnetwork.photonmessaging.exceptions.NotConnectedException;
import io.bosonnetwork.photonmessaging.exceptions.rpc.RevisionOutdateException;
import io.bosonnetwork.photonmessaging.impl.database.SqliteDatabase;
import io.bosonnetwork.photonmessaging.impl.rpc.RpcErrorCode;
import io.bosonnetwork.photonmessaging.impl.rpc.RpcMethod;
import io.bosonnetwork.photonmessaging.impl.rpc.RpcRequest;
import io.bosonnetwork.photonmessaging.impl.rpc.RpcResponse;
import io.bosonnetwork.utils.Base58;

@ExtendWith(VertxExtension.class)
class PhotonMessagingClientMqtt5Tests {
	@TempDir Path directory;

	private final Signature.KeyPair serviceKey = Signature.KeyPair.random();
	private final Signature.KeyPair userKey = Signature.KeyPair.random();
	private final Signature.KeyPair deviceKey = Signature.KeyPair.random();
	private final AtomicInteger revision = new AtomicInteger(17);
	private final BlockingQueue<MqttEndpoint> connections = new LinkedBlockingQueue<>();
	private final Semaphore subscriptions = new Semaphore(0);
	private MqttServer server;
	private SqliteDatabase store;
	private PhotonMessagingClient client;

	private void startClient(Vertx vertx, BiConsumer<MqttEndpoint, MqttPublishMessage> onPublish) throws Exception {
		server = await(MqttServer.create(vertx).endpointHandler(endpoint -> {
			connections.add(endpoint);
			endpoint.publishAutoAck(false);
			endpoint.publishHandler(message -> onPublish.accept(endpoint, message));
			endpoint.subscribeHandler(subscription -> endpoint.subscribeAcknowledge(subscription.messageId(),
					subscription.topicSubscriptions().stream().map(topic -> MqttQoS.AT_LEAST_ONCE).toList()));
			endpoint.unsubscribeHandler(subscription -> endpoint.unsubscribeAcknowledge(subscription.messageId()));
			endpoint.accept(false);
		}).listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture());

		store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("mqtt5.db"), 1) {
			@Override
			public Future<Integer> getContactsRevision() {
				return Future.succeededFuture(revision.get());
			}
		};
		Configuration config = Configuration.builder()
				.userKey(userKey).deviceKey(deviceKey).servicePeerId(Id.of(serviceKey.publicKey().bytes()))
				.serviceEndpoint("mqtt://127.0.0.1:" + server.actualPort())
				.dataDir(directory).store(store).build();
		client = new PhotonMessagingClient(vertx, null, config);
		client.addConnectionListener(new ConnectionListener() {
			@Override public void onConnecting() {}
			@Override public void onConnected() { subscriptions.release(); }
			@Override public void onDisconnected() {}
			@Override public void onContactSynced() {}
		});
		await(client.start());
	}

	@AfterEach
	void closeClientAndServer() throws Exception {
		try {
			if (client != null)
				await(client.stop());
		} finally {
			if (server != null)
				await(server.close().toCompletionStage().toCompletableFuture());
		}
	}

	@Test
	void negativePubackFailsTheSendAndKeepsConnectionUsable(Vertx vertx) throws Exception {
		AtomicInteger publishes = new AtomicInteger();
		startClient(vertx, (endpoint, message) -> {
			MqttPubAckReasonCode code = publishes.incrementAndGet() == 1
					? MqttPubAckReasonCode.NOT_AUTHORIZED : MqttPubAckReasonCode.NO_MATCHING_SUBSCRIBERS;
			endpoint.publishAcknowledge(message.messageId(), code, MqttProperties.NO_PROPERTIES);
		});
		awaitConnection(17);

		Id rejectedRecipient = randomId();
		ExecutionException failure = assertThrows(ExecutionException.class,
				() -> await(client.friendRequest(rejectedRecipient, "rejected")));
		MessagingException rejection = assertInstanceOf(MessagingException.class, failure.getCause());
		assertTrue(rejection.getMessage().contains("NOT_AUTHORIZED"));
		assertTrue(await(client.getFriendRequest(rejectedRecipient)).isEmpty());
		assertTrue(client.isConnected());
		await(client.friendRequest(randomId(), "acknowledged"));
		assertEquals(2, publishes.get());
		assertTrue(connections.isEmpty());
	}

	@Test
	void acceptFriendRequestWaitsForPubackBeforeAccepting(Vertx vertx) throws Exception {
		startClient(vertx, (endpoint, message) ->
				endpoint.publishAcknowledge(message.messageId(), MqttPubAckReasonCode.NOT_AUTHORIZED, MqttProperties.NO_PROPERTIES));
		awaitConnection(17);

		Id peer = randomId();
		Id incomingMessageId = randomId();
		long now = System.currentTimeMillis();
		await(store.putFriendRequest(new MessagingStore.StoredFriendRequest(peer, peer, "hi", now, now, false, null, 0L,
				incomingMessageId, null, DeliveryStatus.UNDELIVERED, null, 0L))
				.toCompletionStage().toCompletableFuture());

		ExecutionException failure = assertThrows(ExecutionException.class,
				() -> await(client.acceptFriendRequest(peer)));
		MessagingException rejection = assertInstanceOf(MessagingException.class, failure.getCause());
		assertTrue(rejection.getMessage().contains("NOT_AUTHORIZED"));

		FriendRequest stored = await(client.getFriendRequest(peer)).orElseThrow();
		assertFalse(stored.isAccepted());
		assertEquals(incomingMessageId, stored.getMessageId());
	}

	@Test
	void rpcCallFailsFastOnNegativePubackAndDisconnect(Vertx vertx) throws Exception {
		AtomicInteger publishes = new AtomicInteger();
		startClient(vertx, (endpoint, message) -> {
			if (publishes.incrementAndGet() == 1) {
				endpoint.publishAcknowledge(message.messageId(), MqttPubAckReasonCode.NOT_AUTHORIZED, MqttProperties.NO_PROPERTIES);
			} else {
				endpoint.close();
			}
		});
		awaitConnection(17);

		ExecutionException rejected = assertThrows(ExecutionException.class,
				() -> await(client.getSessions()));
		MessagingException rejection = assertInstanceOf(MessagingException.class, rejected.getCause());
		assertTrue(rejection.getMessage().contains("NOT_AUTHORIZED"));

		ExecutionException disconnected = assertThrows(ExecutionException.class,
				() -> await(client.getSessions()));
		assertInstanceOf(NotConnectedException.class, disconnected.getCause());
	}

	@Test
	void reconnectsAfterDisconnectBeforePuback(Vertx vertx) throws Exception {
		AtomicInteger publishes = new AtomicInteger();
		startClient(vertx, (endpoint, message) -> {
			if (publishes.incrementAndGet() == 1) {
				revision.set(18);
				endpoint.close();
			} else {
				endpoint.publishAcknowledge(message.messageId());
			}
		});
		String initialProof = awaitConnection(17);

		Id recipient = randomId();
		ExecutionException failure = assertThrows(ExecutionException.class,
				() -> await(client.friendRequest(recipient, "lost acknowledgement")));
		assertInstanceOf(NotConnectedException.class, failure.getCause());
		assertNotEquals(initialProof, awaitConnection(18));
		assertEquals(1, publishes.get(), "the unconfirmed publish must not be replayed");
		assertTrue(await(client.getFriendRequest(recipient)).isPresent());
		await(client.friendRequest(randomId(), "after reconnect"));
		assertEquals(2, publishes.get());
	}

	@Test
	void deriveFriendSessionKeyIsDeterministicAndMatchesRustVector() {
		byte[] userSeed = new byte[32];
		Arrays.fill(userSeed, (byte) 0x11);
		byte[] peerBytes = new byte[32];
		Arrays.fill(peerBytes, (byte) 0x22);
		byte[] otherPeerBytes = new byte[32];
		Arrays.fill(otherPeerBytes, (byte) 0x33);

		Signature.PrivateKey fixedUserKey = Signature.PrivateKey.fromSeed(userSeed);
		Id fixedPeer = Id.of(peerBytes);
		long createdAt = 1_700_000_000_000L;

		Signature.KeyPair first = PhotonMessagingClient.deriveFriendSessionKey(fixedUserKey, fixedPeer, createdAt);
		Signature.KeyPair second = PhotonMessagingClient.deriveFriendSessionKey(fixedUserKey, fixedPeer, createdAt);
		Signature.KeyPair otherTime = PhotonMessagingClient.deriveFriendSessionKey(fixedUserKey, fixedPeer, createdAt + 1);
		Signature.KeyPair otherPeer = PhotonMessagingClient.deriveFriendSessionKey(fixedUserKey, Id.of(otherPeerBytes), createdAt);

		assertTrue(Arrays.equals(first.privateKey().bytes(), second.privateKey().bytes()));
		assertEquals("42e60309c9fc140969e1f8bc930fb7ca34ccf2153f9e11fe36f46270a7b256d9",
				HexFormat.of().formatHex(first.privateKey().seed()));
		assertFalse(Arrays.equals(first.privateKey().bytes(), otherTime.privateKey().bytes()));
		assertFalse(Arrays.equals(first.privateKey().bytes(), otherPeer.privateKey().bytes()));
	}

	@Test
	void acceptFriendRequestReusesDeterministicSessionKeyOnRetry(Vertx vertx) throws Exception {
		List<byte[]> capturedPayloads = Collections.synchronizedList(new ArrayList<>());
		startClient(vertx, (endpoint, message) -> {
			capturedPayloads.add(message.payload().getBytes());
			endpoint.publishAcknowledge(message.messageId(), MqttPubAckReasonCode.NOT_AUTHORIZED, MqttProperties.NO_PROPERTIES);
		});
		awaitConnection(17);

		Signature.KeyPair peerKey = Signature.KeyPair.random();
		Id peerId = Id.of(peerKey.publicKey().bytes());
		Id userId = Id.of(userKey.publicKey().bytes());
		long now = System.currentTimeMillis();
		await(store.putFriendRequest(new MessagingStore.StoredFriendRequest(peerId, peerId, "hi", now, now, false, null, 0L,
				randomId(), null, DeliveryStatus.UNDELIVERED, null, 0L))
				.toCompletionStage().toCompletableFuture());

		// Two unconfirmed accept attempts (e.g. lost or rejected PUBACK) must carry the exact same session key.
		assertThrows(ExecutionException.class, () -> await(client.acceptFriendRequest(peerId)));
		assertThrows(ExecutionException.class, () -> await(client.acceptFriendRequest(peerId)));
		assertEquals(2, capturedPayloads.size());

		CryptoContext serverContext = new CryptoIdentity(serviceKey)
				.createCryptoContext(Id.of(deviceKey.publicKey().bytes()));
		CryptoIdentity peerIdentity = new CryptoIdentity(peerKey);

		BytesMessage firstMsg = BytesMessage.parse(serverContext.decrypt(capturedPayloads.get(0)));
		BytesMessage secondMsg = BytesMessage.parse(serverContext.decrypt(capturedPayloads.get(1)));
		Handshake firstHs = Handshake.parse(peerIdentity.decrypt(userId, firstMsg.getPayload()));
		Handshake secondHs = Handshake.parse(peerIdentity.decrypt(userId, secondMsg.getPayload()));
		assertEquals(Handshake.Type.FRIEND_REQUEST_ACCEPT, firstHs.getType());
		assertEquals(Handshake.Type.FRIEND_REQUEST_ACCEPT, secondHs.getType());

		byte[] firstSessionKey = firstHs.getBody();
		byte[] secondSessionKey = secondHs.getBody();
		assertEquals(Signature.PrivateKey.BYTES, firstSessionKey.length);
		assertTrue(Arrays.equals(firstSessionKey, secondSessionKey),
				"retried friend acceptance must reuse the same session key");
		assertTrue(Arrays.equals(
				PhotonMessagingClient.deriveFriendSessionKey(userKey.privateKey(), peerId, now).privateKey().bytes(),
				firstSessionKey));
	}

	@Test
	void backgroundReconnectTerminalRefusalStopsClientNotifiesListenerAndAllowsRestart(Vertx vertx) throws Exception {
		AtomicInteger attempts = new AtomicInteger();
		CompletableFuture<ConnectionException> failureFuture = new CompletableFuture<>();
		server = await(MqttServer.create(vertx).endpointHandler(endpoint -> {
			int attempt = attempts.incrementAndGet();
			if (attempt == 2) {
				endpoint.reject(MqttConnectReturnCode.CONNECTION_REFUSED_QUOTA_EXCEEDED);
				return;
			}
			connections.add(endpoint);
			endpoint.publishAutoAck(false);
			endpoint.subscribeHandler(subscription -> endpoint.subscribeAcknowledge(subscription.messageId(),
					subscription.topicSubscriptions().stream().map(topic -> MqttQoS.AT_LEAST_ONCE).toList()));
			endpoint.unsubscribeHandler(subscription -> endpoint.unsubscribeAcknowledge(subscription.messageId()));
			endpoint.accept(false);
		}).listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture());

		store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("mqtt5-reconnect-refusal.db"), 1) {
			@Override
			public Future<Integer> getContactsRevision() {
				return Future.succeededFuture(revision.get());
			}
		};
		Configuration config = Configuration.builder()
				.userKey(userKey).deviceKey(deviceKey).servicePeerId(Id.of(serviceKey.publicKey().bytes()))
				.serviceEndpoint("mqtt://127.0.0.1:" + server.actualPort())
				.dataDir(directory).store(store).build();
		client = new PhotonMessagingClient(vertx, null, config);
		client.addConnectionListener(new ConnectionListener() {
			@Override public void onConnected() { subscriptions.release(); }
			@Override public void onContactSynced() {}
			@Override public void onConnectionFailed(ConnectionException cause) { failureFuture.complete(cause); }
		});

		await(client.start());
		MqttEndpoint first = connections.poll(10, TimeUnit.SECONDS);
		assertNotNull(first);
		assertTrue(subscriptions.tryAcquire(10, TimeUnit.SECONDS));

		// Drop the first connection; background reconnect (attempt 2) hits terminal QUOTA_EXCEEDED.
		first.close();
		ConnectionException failure = await(failureFuture);
		assertEquals(ConnectionException.Reason.SESSION_LIMIT_EXCEEDED, failure.reason());
		assertFalse(client.isRunning(), "terminal reconnect refusal must leave client stopped");
		assertFalse(client.isConnected());

		// A subsequent start() must cleanly restart the client (attempt 3 succeeds).
		await(client.start());
		awaitConnection(17);
		assertTrue(client.isRunning());
		assertTrue(client.isConnected());
		assertEquals(3, attempts.get());
	}

	@Test
	void delayedAcceptPubackDoesNotModifyReplacementRequest(Vertx vertx) throws Exception {
		CompletableFuture<Runnable> ackPublish = new CompletableFuture<>();
		startClient(vertx, (endpoint, message) ->
				ackPublish.complete(() -> endpoint.publishAcknowledge(
						message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES)));

		Id peer = randomId();
		Id originalId = randomId();
		Id replacementId = randomId();
		long now = System.currentTimeMillis();
		await(store.putFriendRequest(new MessagingStore.StoredFriendRequest(
				peer, peer, "first", now, now, false, null, 0L,
				originalId, null, DeliveryStatus.UNDELIVERED, null, 0L)).toCompletionStage().toCompletableFuture());

		CompletableFuture<Void> accepting = client.acceptFriendRequest(peer);
		Runnable releasePuback = ackPublish.get(10, TimeUnit.SECONDS);

		// While acceptFriendRequest waits for PUBACK, the stored request is replaced by a new incoming one.
		await(store.putFriendRequest(new MessagingStore.StoredFriendRequest(
				peer, peer, "replacement", now + 100L, now + 100L, false, null, 0L,
				replacementId, null, DeliveryStatus.UNDELIVERED, null, 0L)).toCompletionStage().toCompletableFuture());

		releasePuback.run();
		await(accepting);

		FriendRequest saved = await(client.getFriendRequest(peer)).orElseThrow();
		assertFalse(saved.isAccepted());
		assertEquals(replacementId, saved.getMessageId());
		assertEquals("replacement", saved.getHello());
		assertEquals(DeliveryStatus.UNDELIVERED, saved.getDeliveryStatus());
		assertTrue(await(client.getContact(peer)).isEmpty());
	}

	@Test
	void concurrentAcceptEchoBeforePubackStillAddsFriendContact(Vertx vertx) throws Exception {
		Id serviceId = Id.of(serviceKey.publicKey().bytes());
		Id userId = Id.of(userKey.publicKey().bytes());
		CryptoContext serverContext = new CryptoIdentity(serviceKey)
				.createCryptoContext(Id.of(deviceKey.publicKey().bytes()));
		CompletableFuture<Runnable> ackAcceptPublish = new CompletableFuture<>();
		AtomicInteger contactMutateCalls = new AtomicInteger();

		startClient(vertx, (endpoint, message) -> {
			try {
				BytesMessage bm = BytesMessage.parse(serverContext.decrypt(message.payload().getBytes()));
				if (bm.getType() == Message.Type.HANDSHAKE_MESSAGE) {
					ackAcceptPublish.complete(() -> endpoint.publishAcknowledge(
							message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES));
				} else if (bm.getType() == Message.Type.CONTROL_MESSAGE && bm.getRecipient().equals(serviceId)) {
					RpcRequest req = RpcRequest.parse(bm.getPayload());
					endpoint.publishAcknowledge(message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES);
					if (req.getMethod() == RpcMethod.CONTACT_MUTATE) {
						contactMutateCalls.incrementAndGet();
						BytesMessage resp = new BytesMessage(randomId(), userId, Message.Type.CONTROL_MESSAGE,
								System.currentTimeMillis(), RpcResponse.contactMutate(req.getId(), 18).serialize());
						resp.setFrom(serviceId);
						endpoint.publish("d/i", io.vertx.core.buffer.Buffer.buffer(serverContext.encrypt(resp.serialize())),
								MqttQoS.AT_LEAST_ONCE, false, false);
					}
				}
			} catch (Exception e) {
				throw new RuntimeException(e);
			}
		});
		awaitConnection(17);

		Id peer = randomId();
		Id originalId = randomId();
		Id otherDeviceAcceptId = randomId();
		long now = System.currentTimeMillis();
		await(store.putFriendRequest(new MessagingStore.StoredFriendRequest(
				peer, peer, "hi", now, now, false, null, 0L,
				originalId, null, DeliveryStatus.UNDELIVERED, null, 0L)).toCompletionStage().toCompletableFuture());

		CompletableFuture<Void> accepting = client.acceptFriendRequest(peer);
		Runnable releasePuback = ackAcceptPublish.get(10, TimeUnit.SECONDS);

		// Simulate another device's u/o FRIEND_REQUEST_ACCEPT echo marking the SAME request accepted before PUBACK.
		assertTrue(await(store.updateFriendRequestAccepted(peer, originalId, userId, now + 5L, now + 5L, otherDeviceAcceptId)
				.toCompletionStage().toCompletableFuture()));

		releasePuback.run();
		await(accepting);

		// Even though the other device's echo already marked accepted, this device must still add the friend contact.
		assertEquals(1, contactMutateCalls.get());
		Contact friend = await(client.getContact(peer)).orElseThrow();
		assertEquals(Contact.Type.FRIEND, friend.getType());
		// The concurrent device's acceptance messageId already recorded on the row is preserved.
		FriendRequest saved = await(client.getFriendRequest(peer)).orElseThrow();
		assertTrue(saved.isAccepted());
		assertEquals(otherDeviceAcceptId, saved.getMessageId());
	}

	@Test
	void concurrentAcceptResyncsAndRetriesAddWhenUnrelatedContactEditAdvancesRevision(Vertx vertx) throws Exception {
		Id serviceId = Id.of(serviceKey.publicKey().bytes());
		Id userId = Id.of(userKey.publicKey().bytes());
		CryptoContext serverContext = new CryptoIdentity(serviceKey)
				.createCryptoContext(Id.of(deviceKey.publicKey().bytes()));
		CryptoContext selfContext = new CryptoIdentity(userKey).createCryptoContext(userId);
		CompletableFuture<Runnable> ackAcceptPublish = new CompletableFuture<>();
		AtomicInteger contactMutateCalls = new AtomicInteger();
		AtomicInteger contactSyncCalls = new AtomicInteger();
		Id unrelatedPeer = randomId();
		Friend unrelatedFriend = new Friend(unrelatedPeer, selfContext.encrypt(new byte[Signature.PrivateKey.BYTES]), "other");

		startClient(vertx, (endpoint, message) -> {
			try {
				BytesMessage bm = BytesMessage.parse(serverContext.decrypt(message.payload().getBytes()));
				if (bm.getType() == Message.Type.HANDSHAKE_MESSAGE) {
					ackAcceptPublish.complete(() -> endpoint.publishAcknowledge(
							message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES));
				} else if (bm.getType() == Message.Type.CONTROL_MESSAGE && bm.getRecipient().equals(serviceId)) {
					RpcRequest req = RpcRequest.parse(bm.getPayload());
					endpoint.publishAcknowledge(message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES);
					RpcResponse response = null;
					if (req.getMethod() == RpcMethod.CONTACT_MUTATE) {
						int attempt = contactMutateCalls.incrementAndGet();
						ContactMutation mutation = req.getParams();
						if (attempt == 1) {
							assertEquals(17, mutation.getRevision());
							response = RpcResponse.error(req.getId(), RpcMethod.CONTACT_MUTATE,
									RpcErrorCode.REVISION_OUT_DATE, "out of date");
						} else {
							assertEquals(18, mutation.getRevision());
							response = RpcResponse.contactMutate(req.getId(), 19);
						}
					} else if (req.getMethod() == RpcMethod.CONTACT_SYNC) {
						contactSyncCalls.incrementAndGet();
						ContactSync delta = ContactSync.delta(18,
								List.of(ContactMutation.add(17, unrelatedFriend.toOpaque(selfContext))));
						response = RpcResponse.contactSync(req.getId(), delta);
					}
					if (response != null) {
						BytesMessage resp = new BytesMessage(randomId(), userId, Message.Type.CONTROL_MESSAGE,
								System.currentTimeMillis(), response.serialize());
						resp.setFrom(serviceId);
						endpoint.publish("d/i", io.vertx.core.buffer.Buffer.buffer(serverContext.encrypt(resp.serialize())),
								MqttQoS.AT_LEAST_ONCE, false, false);
					}
				}
			} catch (Exception e) {
				throw new RuntimeException(e);
			}
		});
		awaitConnection(17);

		Id peer = randomId();
		Id originalId = randomId();
		Id otherDeviceAcceptId = randomId();
		long now = System.currentTimeMillis();
		await(store.putFriendRequest(new MessagingStore.StoredFriendRequest(
				peer, peer, "hi", now, now, false, null, 0L,
				originalId, null, DeliveryStatus.UNDELIVERED, null, 0L)).toCompletionStage().toCompletableFuture());

		CompletableFuture<Void> accepting = client.acceptFriendRequest(peer);
		Runnable releasePuback = ackAcceptPublish.get(10, TimeUnit.SECONDS);

		assertTrue(await(store.updateFriendRequestAccepted(peer, originalId, userId, now + 5L, now + 5L, otherDeviceAcceptId)
				.toCompletionStage().toCompletableFuture()));

		releasePuback.run();
		await(accepting);

		assertEquals(2, contactMutateCalls.get());
		assertEquals(1, contactSyncCalls.get());
		assertEquals(Contact.Type.FRIEND, await(client.getContact(peer)).orElseThrow().getType());
		assertEquals(Contact.Type.FRIEND, await(client.getContact(unrelatedPeer)).orElseThrow().getType());
	}

	@Test
	void concurrentAcceptSucceedsWithoutRetryWhenResyncShowsFriendAlreadyAdded(Vertx vertx) throws Exception {
		Id serviceId = Id.of(serviceKey.publicKey().bytes());
		Id userId = Id.of(userKey.publicKey().bytes());
		CryptoContext serverContext = new CryptoIdentity(serviceKey)
				.createCryptoContext(Id.of(deviceKey.publicKey().bytes()));
		CryptoContext selfContext = new CryptoIdentity(userKey).createCryptoContext(userId);
		CompletableFuture<Runnable> ackAcceptPublish = new CompletableFuture<>();
		AtomicInteger contactMutateCalls = new AtomicInteger();
		AtomicInteger contactSyncCalls = new AtomicInteger();
		Id peer = randomId();
		Friend syncedFriend = new Friend(peer, selfContext.encrypt(new byte[Signature.PrivateKey.BYTES]), null);

		startClient(vertx, (endpoint, message) -> {
			try {
				BytesMessage bm = BytesMessage.parse(serverContext.decrypt(message.payload().getBytes()));
				if (bm.getType() == Message.Type.HANDSHAKE_MESSAGE) {
					ackAcceptPublish.complete(() -> endpoint.publishAcknowledge(
							message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES));
				} else if (bm.getType() == Message.Type.CONTROL_MESSAGE && bm.getRecipient().equals(serviceId)) {
					RpcRequest req = RpcRequest.parse(bm.getPayload());
					endpoint.publishAcknowledge(message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES);
					RpcResponse response = null;
					if (req.getMethod() == RpcMethod.CONTACT_MUTATE) {
						contactMutateCalls.incrementAndGet();
						response = RpcResponse.error(req.getId(), RpcMethod.CONTACT_MUTATE,
								RpcErrorCode.REVISION_OUT_DATE, "out of date");
					} else if (req.getMethod() == RpcMethod.CONTACT_SYNC) {
						contactSyncCalls.incrementAndGet();
						ContactSync delta = ContactSync.delta(18,
								List.of(ContactMutation.add(17, syncedFriend.toOpaque(selfContext))));
						response = RpcResponse.contactSync(req.getId(), delta);
					}
					if (response != null) {
						BytesMessage resp = new BytesMessage(randomId(), userId, Message.Type.CONTROL_MESSAGE,
								System.currentTimeMillis(), response.serialize());
						resp.setFrom(serviceId);
						endpoint.publish("d/i", io.vertx.core.buffer.Buffer.buffer(serverContext.encrypt(resp.serialize())),
								MqttQoS.AT_LEAST_ONCE, false, false);
					}
				}
			} catch (Exception e) {
				throw new RuntimeException(e);
			}
		});
		awaitConnection(17);

		Id originalId = randomId();
		Id otherDeviceAcceptId = randomId();
		long now = System.currentTimeMillis();
		await(store.putFriendRequest(new MessagingStore.StoredFriendRequest(
				peer, peer, "hi", now, now, false, null, 0L,
				originalId, null, DeliveryStatus.UNDELIVERED, null, 0L)).toCompletionStage().toCompletableFuture());

		CompletableFuture<Void> accepting = client.acceptFriendRequest(peer);
		Runnable releasePuback = ackAcceptPublish.get(10, TimeUnit.SECONDS);

		assertTrue(await(store.updateFriendRequestAccepted(peer, originalId, userId, now + 5L, now + 5L, otherDeviceAcceptId)
				.toCompletionStage().toCompletableFuture()));

		releasePuback.run();
		await(accepting);

		assertEquals(1, contactMutateCalls.get());
		assertEquals(1, contactSyncCalls.get());
		assertEquals(Contact.Type.FRIEND, await(client.getContact(peer)).orElseThrow().getType());
	}

	@Test
	void concurrentAcceptFailsWhenRevisionStillConflictsWithoutFriend(Vertx vertx) throws Exception {
		Id serviceId = Id.of(serviceKey.publicKey().bytes());
		Id userId = Id.of(userKey.publicKey().bytes());
		CryptoContext serverContext = new CryptoIdentity(serviceKey)
				.createCryptoContext(Id.of(deviceKey.publicKey().bytes()));
		CompletableFuture<Runnable> ackAcceptPublish = new CompletableFuture<>();
		AtomicInteger contactMutateCalls = new AtomicInteger();
		AtomicInteger contactSyncCalls = new AtomicInteger();

		startClient(vertx, (endpoint, message) -> {
			try {
				BytesMessage bm = BytesMessage.parse(serverContext.decrypt(message.payload().getBytes()));
				if (bm.getType() == Message.Type.HANDSHAKE_MESSAGE) {
					ackAcceptPublish.complete(() -> endpoint.publishAcknowledge(
							message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES));
				} else if (bm.getType() == Message.Type.CONTROL_MESSAGE && bm.getRecipient().equals(serviceId)) {
					RpcRequest req = RpcRequest.parse(bm.getPayload());
					endpoint.publishAcknowledge(message.messageId(), MqttPubAckReasonCode.SUCCESS, MqttProperties.NO_PROPERTIES);
					RpcResponse response = null;
					if (req.getMethod() == RpcMethod.CONTACT_MUTATE) {
						contactMutateCalls.incrementAndGet();
						response = RpcResponse.error(req.getId(), RpcMethod.CONTACT_MUTATE,
								RpcErrorCode.REVISION_OUT_DATE, "out of date");
					} else if (req.getMethod() == RpcMethod.CONTACT_SYNC) {
						contactSyncCalls.incrementAndGet();
						response = RpcResponse.contactSync(req.getId(), ContactSync.upToDate(17));
					}
					if (response != null) {
						BytesMessage resp = new BytesMessage(randomId(), userId, Message.Type.CONTROL_MESSAGE,
								System.currentTimeMillis(), response.serialize());
						resp.setFrom(serviceId);
						endpoint.publish("d/i", io.vertx.core.buffer.Buffer.buffer(serverContext.encrypt(resp.serialize())),
								MqttQoS.AT_LEAST_ONCE, false, false);
					}
				}
			} catch (Exception e) {
				throw new RuntimeException(e);
			}
		});
		awaitConnection(17);

		Id peer = randomId();
		Id originalId = randomId();
		Id otherDeviceAcceptId = randomId();
		long now = System.currentTimeMillis();
		await(store.putFriendRequest(new MessagingStore.StoredFriendRequest(
				peer, peer, "hi", now, now, false, null, 0L,
				originalId, null, DeliveryStatus.UNDELIVERED, null, 0L)).toCompletionStage().toCompletableFuture());

		CompletableFuture<Void> accepting = client.acceptFriendRequest(peer);
		Runnable releasePuback = ackAcceptPublish.get(10, TimeUnit.SECONDS);

		assertTrue(await(store.updateFriendRequestAccepted(peer, originalId, userId, now + 5L, now + 5L, otherDeviceAcceptId)
				.toCompletionStage().toCompletableFuture()));

		releasePuback.run();
		ExecutionException error = assertThrows(ExecutionException.class, () -> await(accepting));
		assertInstanceOf(RevisionOutdateException.class, error.getCause());
		assertEquals(3, contactMutateCalls.get());
		assertEquals(3, contactSyncCalls.get());
		assertTrue(await(client.getContact(peer)).isEmpty());
	}

	private String awaitConnection(int expectedRevision) throws InterruptedException {
		MqttEndpoint endpoint = connections.poll(10, TimeUnit.SECONDS);
		assertNotNull(endpoint, "expected CONNECT");
		assertTrue(subscriptions.tryAcquire(10, TimeUnit.SECONDS), "expected SUBACK");
		assertEquals(MqttVersion.MQTT_5.protocolLevel(), endpoint.protocolVersion());
		assertEquals(Id.of(deviceKey.publicKey().bytes()).toBase58String(), endpoint.clientIdentifier());
		assertEquals(Id.of(userKey.publicKey().bytes()).toBase58String(), endpoint.auth().getUsername());
		assertFalse(endpoint.isCleanSession());
		assertEquals(-1, endpoint.connectProperties().getProperty(MqttProperties.SESSION_EXPIRY_INTERVAL).value());
		MqttProperties.UserProperties properties = assertInstanceOf(MqttProperties.UserProperties.class,
				endpoint.connectProperties().getProperty(MqttProperties.USER_PROPERTY));
		assertEquals(List.of(Integer.toString(expectedRevision)), properties.value().stream()
				.filter(property -> property.key.equals("contactsRevision")).map(property -> property.value).toList());

		String proof = endpoint.auth().getPassword();
		byte[] bytes = Base58.decode(proof);
		assertEquals(80, bytes.length);
		assertTrue(deviceKey.publicKey().verify(Arrays.copyOfRange(bytes, 0, 16), Arrays.copyOfRange(bytes, 16, 80)));
		return proof;
	}

	private static Id randomId() {
		return Id.of(Signature.KeyPair.random().publicKey().bytes());
	}

	private static <T> T await(CompletableFuture<T> future) throws Exception {
		return future.get(10, TimeUnit.SECONDS);
	}
}
