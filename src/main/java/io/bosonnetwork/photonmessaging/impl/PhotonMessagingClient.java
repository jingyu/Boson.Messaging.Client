/*
 * Copyright (c) 2023 -      bosonnetwork.io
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

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.TrustOptions;
import io.vertx.mqtt.MqttClient;
import io.vertx.mqtt.MqttClientOptions;
import io.vertx.mqtt.MqttConnectionException;
import io.vertx.mqtt.messages.MqttPubAckMessage;
import io.vertx.mqtt.messages.MqttPublishMessage;
import io.vertx.mqtt.messages.MqttSubAckMessage;
import io.vertx.mqtt.messages.codes.MqttPubAckReasonCode;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.bosonnetwork.CryptoContext;
import io.bosonnetwork.Id;
import io.bosonnetwork.Node;
import io.bosonnetwork.PeerInfo;
import io.bosonnetwork.crypto.CryptoException;
import io.bosonnetwork.crypto.CryptoIdentity;
import io.bosonnetwork.crypto.Hash;
import io.bosonnetwork.crypto.HybridTrustManager;
import io.bosonnetwork.crypto.KeyDerivation;
import io.bosonnetwork.crypto.Random;
import io.bosonnetwork.crypto.Signature;
import io.bosonnetwork.json.Json;
import io.bosonnetwork.photonmessaging.Channel;
import io.bosonnetwork.photonmessaging.ChannelListener;
import io.bosonnetwork.photonmessaging.Configuration;
import io.bosonnetwork.photonmessaging.ConnectionListener;
import io.bosonnetwork.photonmessaging.Contact;
import io.bosonnetwork.photonmessaging.ContactListener;
import io.bosonnetwork.photonmessaging.Conversation;
import io.bosonnetwork.photonmessaging.FriendRequest;
import io.bosonnetwork.photonmessaging.FriendRequestListener;
import io.bosonnetwork.photonmessaging.InviteTicket;
import io.bosonnetwork.photonmessaging.Message;
import io.bosonnetwork.photonmessaging.MessageDeliveryReceipt;
import io.bosonnetwork.photonmessaging.MessageListener;
import io.bosonnetwork.photonmessaging.MessagingClient;
import io.bosonnetwork.photonmessaging.MessagingStore;
import io.bosonnetwork.photonmessaging.SessionInfo;
import io.bosonnetwork.photonmessaging.SessionListener;
import io.bosonnetwork.photonmessaging.exceptions.AlreadyMemberException;
import io.bosonnetwork.photonmessaging.exceptions.ChannelNotExistsException;
import io.bosonnetwork.photonmessaging.exceptions.ConnectionException;
import io.bosonnetwork.photonmessaging.exceptions.ContactNotExistsException;
import io.bosonnetwork.photonmessaging.exceptions.InsufficientPermissionException;
import io.bosonnetwork.photonmessaging.exceptions.MessageTimeoutException;
import io.bosonnetwork.photonmessaging.exceptions.MessagingException;
import io.bosonnetwork.photonmessaging.exceptions.NotChannelMemberException;
import io.bosonnetwork.photonmessaging.exceptions.NotConnectedException;
import io.bosonnetwork.photonmessaging.exceptions.RevisionNotMonotonicException;
import io.bosonnetwork.photonmessaging.exceptions.rpc.ContactAlreadyExistsException;
import io.bosonnetwork.photonmessaging.exceptions.rpc.RevisionOutdateException;
import io.bosonnetwork.photonmessaging.impl.database.SqliteDatabase;
import io.bosonnetwork.photonmessaging.impl.dto.ChannelInfo;
import io.bosonnetwork.photonmessaging.impl.dto.ChannelMembersRole;
import io.bosonnetwork.photonmessaging.impl.dto.ChannelSessionKeyRotation;
import io.bosonnetwork.photonmessaging.impl.dto.NewChannelInfo;
import io.bosonnetwork.photonmessaging.impl.dto.OpaqueContact;
import io.bosonnetwork.photonmessaging.impl.rpc.RpcCall;
import io.bosonnetwork.photonmessaging.impl.rpc.RpcRequest;
import io.bosonnetwork.photonmessaging.impl.rpc.RpcResponse;
import io.bosonnetwork.utils.Base58;
import io.bosonnetwork.vertx.ContextualFuture;
import io.bosonnetwork.vertx.VertxContext;

@SuppressWarnings("CodeBlock2Expr")
public class PhotonMessagingClient implements MessagingClient {
	private static final long NO_TIMER = -1L;

	private final VertxContext context;
	private final @Nullable Node node;
	private final Configuration config;

	private final CryptoIdentity userIdentity;
	private final CryptoIdentity deviceIdentity;
	private final Id homePeerId;
	private final CryptoContext serviceContext;
	private final CryptoContext selfContext;

	private @Nullable URI serviceEndpoint;
	private @Nullable MqttClient mqttClient;
	private @Nullable MqttClient connectingClient;
	private int failures;
	private final PhotonMessagingListeners listeners;
	private final MessagingRepository repository;

	private volatile int contactsRevision;
	private final AtomicLong lastOriginTimestamp = new AtomicLong();
	// Contact syncs are applied one at a time, in arrival order (see enqueueContactSync).
	// Confined to the client's event-loop context, like the in-flight collections below.
	private Future<Void> contactSyncChain;
	private int contactSyncGeneration;
	private final AsyncCache<Id, PhotonContact> contactCache;
	// Removed channel metadata is only for delayed leave notifications, never ordinary lookups.
	private final AsyncCache<Id, RelicChannel> relicChannelCache;
	private final AsyncCache<Id, PhotonConversation> conversationCache;
	// A receipt can arrive while another device's outbox copy is still being decrypted or stored.
	private final AsyncCache<Id, MessageDeliveryReceipt> earlyReceipts;

	// Thread-confinement invariant: these collections are accessed ONLY on this client's
	// event-loop context (from sendMessageInternal/sendRpcCall, which public methods reach
	// via context.call, and from the MQTT publish/response handlers which run on the same
	// context). They are therefore intentionally plain HashMaps, not concurrent
	// collections. Do not touch them from any other thread without marshaling onto context first.
	private final Map<Integer, PhotonMessage<?>> inflightMessages;
	private final Map<Long, RpcCall<?>> inflightRpcCalls;

	// Retain the outcome when PUBACK arrives before publish() has returned its packet id.
	private final Map<Integer, MqttPubAckReasonCode> earlyAcknowledgements;

	// NO_TIMER (-1) means "no timer scheduled". Vert.x timer ids are non-negative and start at 0,
	// so 0 is a valid id and cannot be used as the unset sentinel.
	private long periodicTimer = NO_TIMER;
	private long reconnectTimer = NO_TIMER;

	private volatile boolean connected;
	private volatile boolean ready;

	// NO_TIMER (-1) means "no readiness watchdog scheduled" (see periodicTimer note on the sentinel). Armed when
	// the MQTT connection is established (CONNACK) and cancelled once the mandatory startup contact-sync
	// has completed. The service re-pushes contact-sync on every healthy (re)connect, so a connection
	// that is established yet never delivers the sync is half-open/unhealthy; when this fires we force a
	// reconnect to re-establish a live channel that re-triggers the push. Confined to the event-loop
	// context (armed/cancelled only from the MQTT lifecycle callbacks), so a plain long is safe.
	private long readinessWatchdogTimer = NO_TIMER;

	// Lifecycle gate and running status in one. The client is restartable: start() flips
	// false -> true and stop() flips true -> false via compareAndSet, so both are atomic and
	// idempotent (extra/concurrent calls are no-ops). A fresh start() after a completed stop() is
	// safe because start() re-initializes the repository and resets connection/retry state while
	// reusing this client's dedicated VertxContext.
	private final AtomicBoolean running = new AtomicBoolean(false);
	// Incremented on each start() on the client context so in-flight async work (repository init,
	// peer lookup, MQTT connect/subscribe, timers, close callbacks) from a superseded run cannot
	// interfere with a subsequent stop() or restart.
	private int runGeneration;

	private static final Logger log = LoggerFactory.getLogger(PhotonMessagingClient.class);

	// Cadence of the cache maintenance timer (proactive expiry/eviction). The caches are already
	// bounded by maximumSize and expire lazily on access, so this only releases entries that expire
	// and are never touched again; it does not need to be frequent (and a tight loop wastes wakeups,
	// notably on Android). The 5-minute access TTL makes a 1-minute sweep more than adequate.
	private static final long CACHE_MAINTENANCE_INTERVAL_MS = Duration.ofMinutes(1).toMillis();

	// How long to wait, after the MQTT connection is established (CONNACK), for the mandatory startup
	// contact-sync to arrive before treating the channel as unhealthy and forcing a reconnect. The
	// window spans the SUB/SUBACK round-trip plus the sync push; a healthy link completes it in well
	// under a second, so this only affects the pathological half-open case. Kept below the 30s
	// keep-alive so recovery beats the ping timeout.
	private static final long READINESS_WATCHDOG_TIMEOUT_MS = Duration.ofSeconds(20).toMillis();

	private static final byte[] FRIEND_ACCEPT_KDF_CONTEXT = "PHOTONFA".getBytes(StandardCharsets.US_ASCII);

	// Seconds to wait for a QoS-1 publish acknowledgement before failing the message. Applies to publish
	// acknowledgements only - CONNACK and SUBACK are not covered by it - so connection setup is
	// unaffected. Set well above any healthy round trip (a 256 KB payload on a poor link still lands
	// inside it): this is a backstop against an indefinite wait, not a latency budget.
	private static final int ACK_TIMEOUT = 60;

	public PhotonMessagingClient(@Nullable Vertx vertx, @Nullable Node node, Configuration config) {
		// Resolve the Vert.x instance: use the provided one, the current context, or the node's instance
		Vertx v = vertx;
		if (v == null) {
			Context currentContext = Vertx.currentContext();
			v = currentContext != null ? currentContext.owner() : null;
		}
		if (v == null)
			v = node != null ? node.unwrap(Vertx.class).orElse(null) : null;

		Objects.requireNonNull(v, "No Vertx instance available: provide a Vertx, or a Node that exposes one");
		this.context = VertxContext.ofNew(v);
		this.contactSyncChain = this.context.succeededFuture();
		this.config = Objects.requireNonNull(config, "config");
		this.node = config.getServiceEndpoint() == null ? Objects.requireNonNull(node, "node") : node;

		this.userIdentity = new CryptoIdentity(config.getUserKey());
		this.deviceIdentity = new CryptoIdentity(config.getDeviceKey());
		this.homePeerId = config.getServicePeerId();
		try {
			this.serviceContext = deviceIdentity.createCryptoContext(homePeerId);
			this.selfContext = userIdentity.createCryptoContext(userIdentity.getId());
		} catch (CryptoException e) {
			throw new IllegalStateException("Failed to create service encryption context", e);
		}

		this.failures = 0;

		this.inflightMessages = new HashMap<>();
		this.inflightRpcCalls = new HashMap<>();
		this.earlyAcknowledgements = new HashMap<>();

		// Prepare directories with plain NIO so the constructor does not depend on a Vert.x
		// instance (the internal Vertx, if any, does not exist until start()).
		try {
			Files.createDirectories(config.getDataDir());

			MessagingStore store = config.getStore();
			if (store == null) {
				String databaseUri = config.getDatabaseUri();
				// fix the sqlite database file location
				if (databaseUri.startsWith(SqliteDatabase.CONNECTION_URI_PREFIX)) {
					Path dbFile = Paths.get(databaseUri.substring(SqliteDatabase.CONNECTION_URI_PREFIX.length()));
					if (!dbFile.isAbsolute())
						databaseUri = SqliteDatabase.CONNECTION_URI_PREFIX + config.getDataDir().resolve(dbFile).toAbsolutePath();
					else
						Files.createDirectories(dbFile.getParent());
				}

				store = DatabaseStore.create(databaseUri, config.getDatabasePoolSize(), config.getDatabaseSchemaName());
			}

			this.repository = new MessagingRepository(store);
		} catch (IOException e) {
			throw new IllegalStateException("Failed to prepare the client data directory", e);
		}

		this.contactCache = AsyncCache.<Id, PhotonContact>newBuilder()
				.maximumSize(512)
				.expireAfterAccess(Duration.ofMinutes(5))
				.build(id -> repository.getContact(id).map(c -> (PhotonContact) c));

		this.relicChannelCache = AsyncCache.<Id, RelicChannel>newBuilder()
				.maximumSize(512)
				.expireAfterWrite(Duration.ofMinutes(1))
				.build(id -> Future.succeededFuture(null));

		this.conversationCache = AsyncCache.<Id, PhotonConversation>newBuilder()
				.maximumSize(512)
				.expireAfterAccess(Duration.ofMinutes(5))
				.build(id -> repository.getConversation(id).map(c -> (PhotonConversation) c));

		this.earlyReceipts = AsyncCache.<Id, MessageDeliveryReceipt>newBuilder()
				.maximumSize(512)
				.expireAfterWrite(Duration.ofSeconds(30))
				.build(id -> Future.succeededFuture(null));

		this.listeners = new PhotonMessagingListeners();
		this.connected = false;
		this.ready = false;
	}

	Context vertxContext() {
		return context.context();
	}

	/**
	 * The send time of a message from this device, never the same twice: a message id is derived
	 * from the device id and the send time (see {@link DeviceOriginated}), so two messages sent within
	 * the same millisecond - a burst of messages, or a handshake followed by its contact RPC - would
	 * otherwise share an id.
	 */
	long originTimestamp() {
		long now = System.currentTimeMillis();
		return lastOriginTimestamp.updateAndGet(last -> Math.max(now, last + 1));
	}

	@Override
	public Id getUserId() {
		return userIdentity.getId();
	}

	@Override
	public Id getDeviceId() {
		return deviceIdentity.getId();
	}

	@Override
	public Id getServicePeerId() {
		return homePeerId;
	}

	@Override
	public Optional<String> getServiceEndpoint() {
		String endpoint = serviceEndpoint != null ? serviceEndpoint.toString()
				: (config.getServiceEndpoint() != null ? config.getServiceEndpoint().toString() : null);
		return Optional.ofNullable(endpoint);
	}

	@Override
	public java.nio.file.Path getDataDir() {
		return config.getDataDir();
	}

	@Override
	public void addConnectionListener(ConnectionListener listener) {
		listeners.addConnectionListener(listener);
	}

	@Override
	public void removeConnectionListener(ConnectionListener listener) {
		listeners.removeConnectionListener(listener);
	}

	@Override
	public void addMessageListener(MessageListener listener) {
		listeners.addMessageListener(listener);
	}

	@Override
	public void removeMessageListener(MessageListener listener) {
		listeners.removeMessageListener(listener);
	}

	@Override
	public void addChannelListener(ChannelListener listener) {
		listeners.addChannelListener(listener);
	}

	@Override
	public void removeChannelListener(ChannelListener listener) {
		listeners.removeChannelListener(listener);
	}

	@Override
	public void addContactListener(ContactListener listener) {
		listeners.addContactListener(listener);
	}

	@Override
	public void removeContactListener(ContactListener listener) {
		listeners.removeContactListener(listener);
	}

	@Override
	public void addSessionListener(SessionListener listener) {
		listeners.addSessionListener(listener);
	}

	@Override
	public void removeSessionListener(SessionListener listener) {
		listeners.removeSessionListener(listener);
	}

	@Override
	public void addFriendRequestListener(FriendRequestListener listener) {
		listeners.addFriendRequestListener(listener);
	}

	@Override
	public void removeFriendRequestListener(FriendRequestListener listener) {
		listeners.removeFriendRequestListener(listener);
	}

	@Override
	public void removeAllListeners() {
		listeners.removeAllListeners();
	}

	@Override
	public ContextualFuture<Void> start() {
		// Atomic + idempotent false -> true: only a stopped instance actually starts; concurrent/
		// extra start() calls are no-ops. A start() after a completed stop() restarts the client.
		if (!running.compareAndSet(false, true))
			return ContextualFuture.succeededFuture();

		Future<Void> startFuture = context.call(() -> {
			if (!running.get())
				return context.succeededFuture();

			final int generation = ++runGeneration;
			this.connected = false;
			this.ready = false;
			this.failures = 0;

			return repository.initialize(context, this::sessionContextFactory)
					.compose(v -> {
						if (!isCurrentRun(generation))
							return generation == runGeneration ? context.onContext(repository.close()) : context.succeededFuture();
						return connect(generation);
					})
					.onSuccess(v -> {
						if (isCurrentRun(generation)) {
							cancelPeriodicTimer();
							periodicTimer = context.setPeriodic(CACHE_MAINTENANCE_INTERVAL_MS, this::periodicCheck);
						}
					})
					.recover(e -> {
						if (!isCurrentRun(generation))
							return context.failedFuture(e);
						// Roll back so the client can be started again and close any opened repository.
						running.set(false);
						return stopInternal().transform(ignored -> context.failedFuture(e));
					});
		});

		return ContextualFuture.ofCaller(startFuture);
	}

	private boolean isCurrentRun(int generation) {
		return running.get() && generation == runGeneration;
	}

	@Override
	public ContextualFuture<Void> stop() {
		// Atomic + idempotent true -> false: only a running instance actually stops.
		if (!running.compareAndSet(true, false))
			return ContextualFuture.succeededFuture();

		return ContextualFuture.ofCaller(stopInternal());
	}

	@Override
	public boolean isRunning() {
		return running.get();
	}

	@Override
	public boolean isConnected() {
		return connected;
	}

	@Override
	public boolean isReady() {
		return ready;
	}

	private void runningCheck() {
		if (!running.get())
			throw new IllegalStateException("Messaging client is not running");
	}

	@Override
	public Message.Builder message(@Nullable Id recipient) {
		runningCheck();
		return new MessageBuilder(this, recipient);
	}

	@Override
	public ContextualFuture<Optional<Conversation>> getConversation(Id conversationId) {
		Objects.requireNonNull(conversationId, "conversationId");
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), conversationCache.get(conversationId).map(Optional::ofNullable));
	}

	@Override
	public ContextualFuture<List<Conversation>> getConversations() {
		runningCheck();

		Future<List<Conversation>> future = context.call(() -> context.onContext(repository.getAllConversations()).map(convs -> {
			// keep the order, overlay the cached conversations
			Map<Id, Conversation> conversations = new LinkedHashMap<>();
			for (Conversation c : convs) {
				PhotonConversation cached = Objects.requireNonNull(conversationCache.synchronous().asMap()
						.compute(c.getId(), (k, cc) -> cc != null ? cc : (PhotonConversation) c));
				if (cached != c)
					c.getLastMessage().ifPresent(cached::refreshDeliveryStatus);
				conversations.put(c.getId(), cached);
			}

			// Return a **mutable** list
			return new ArrayList<>(conversations.values());
		}));

		return ContextualFuture.ofCaller(future);
	}

	@Override
	public ContextualFuture<Boolean> removeConversations(Collection<Id> conversationIds) {
		Objects.requireNonNull(conversationIds, "conversationIds");
		if (conversationIds.isEmpty())
			return ContextualFuture.succeededFuture(true);
		runningCheck();

		Future<Boolean> future = repository.removeConversations(conversationIds).onSuccess(removed ->
				conversationIds.forEach(id -> conversationCache.synchronous().invalidate(id))
		);
		return ContextualFuture.ofCaller(context.context(), future);
	}

	@Override
	public ContextualFuture<List<Message>> getMessagesBefore(Id conversationId, long until, int limit, int offset) {
		Objects.requireNonNull(conversationId, "conversationId");
		if (limit <= 0 || offset < 0)
			throw new IllegalArgumentException("limit and offset must be positive");
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), repository.getMessagesBefore(conversationId, until, limit, offset).map(List::copyOf));
	}

	@Override
	public ContextualFuture<List<Message>> getMessagesInRange(Id conversationId, long begin, long end) {
		Objects.requireNonNull(conversationId, "conversationId");
		if (begin > end)
			throw new IllegalArgumentException("begin must be less than or equal to end");
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), repository.getMessagesInRange(conversationId, begin, end).map(List::copyOf));
	}

	@Override
	public ContextualFuture<Boolean> removeMessages(Collection<Long> messageIds) {
		Objects.requireNonNull(messageIds, "messageIds");
		if (messageIds.isEmpty())
			return ContextualFuture.succeededFuture(true);
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), repository.removeMessages(messageIds));
	}

	@Override
	public ContextualFuture<Boolean> removeMessages(Id conversationId) {
		Objects.requireNonNull(conversationId, "conversationId");
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), repository.removeMessagesByConversation(conversationId));
	}

	@Override
	public ContextualFuture<List<SessionInfo>> getSessions() {
		runningCheck();

		RpcCall<List<SessionInfo>> call = RpcCall.listSessions();
		return ContextualFuture.ofCaller(context.call(() -> sendRpcCall(homePeerId, call)));
	}

	@Override
	public ContextualFuture<Void> revokeSession(Id deviceId) {
		Objects.requireNonNull(deviceId, "deviceId");
		runningCheck();

		RpcCall<Void> call = RpcCall.revokeSession(deviceId);
		return ContextualFuture.ofCaller(context.call(() -> sendRpcCall(homePeerId, call)));
	}

	@Override
	public ContextualFuture<Void> friendRequest(Id userId, String hello) {
		Objects.requireNonNull(userId, "id");
		Objects.requireNonNull(hello, "hello");
		runningCheck();

		if (userId.equals(getUserId()))
			return ContextualFuture.failedFuture(new IllegalArgumentException("Cannot send friend request to self"));

		// friend request is a notification message to the target user
		long now = originTimestamp();
		Handshake hs = Handshake.friendRequest(hello, now);
		Id messageId = DeviceOriginated.generateId(getDeviceId(), now);
		PhotonFriendRequest request = new PhotonFriendRequest(userId, userIdentity.getId(), hello, now, now, messageId);

		return ContextualFuture.ofCaller(context.call(() ->
				context.onContext(repository.putFriendRequest(request)).compose(vv -> {
					PhotonMessage<Handshake> message = new PhotonMessage<>(messageId,
							userId, Message.Type.HANDSHAKE_MESSAGE, now, hs);
					log.trace("Sending friend request to {}", userId);
					return sendMessageInternal(message)
							.recover(error -> context.onContext(repository.removeFriendRequest(userId))
									.transform(ignored -> context.<Integer>failedFuture(error)))
							.compose(packetId -> context.onContext(message.getFuture()).recover(error -> {
								if (error instanceof PublishRejectedException)
									return context.onContext(repository.removeFriendRequest(userId))
											.transform(ignored -> context.<Void>failedFuture(error));
								return context.failedFuture(error);
							}))
							.onFailure(error -> log.error("Failed to send friend request to {}", userId, error));
				})));
	}

	@Override
	public CompletableFuture<Void> acceptFriendRequest(Id userId) {
		Objects.requireNonNull(userId, "userId");
		runningCheck();

		Future<Void> future = repository.getFriendRequest(userId).compose(fr -> {
			if (fr == null)
				return Future.failedFuture(new IllegalArgumentException("No friend request found"));

			if (fr.getInitiatorId().equals(getUserId()))
				return Future.failedFuture(new IllegalStateException("Cannot accept your own friend request"));

			if (fr.isAccepted())
				return Future.failedFuture(new IllegalStateException("Friend request has already been accepted"));

			if (fr.isExpired())
				return Future.failedFuture(new IllegalStateException("Friend request has expired"));

			return contact(userId).map(contact -> {
				if (contact != null && contact.isBlocked())
					throw new IllegalStateException("Cannot accept a friend request from a blocked user");
				return fr;
			});
		}).compose(fr -> {
			PhotonFriendRequest request = (PhotonFriendRequest) Objects.requireNonNull(fr);
			Signature.KeyPair sessionKeypair = deriveFriendSessionKey(
					config.getUserKey().privateKey(), userId, request.getCreatedAt());
			byte[] sessionKey = sessionKeypair.privateKey().bytes();
			long now = originTimestamp();
			Handshake hs = Handshake.friendRequestAccept(sessionKey, now);

			return context.call(() -> {
				Id expectedMessageId = Objects.requireNonNull(request.getIncomingMessageId());
				Id messageId = DeviceOriginated.generateId(getDeviceId(), now);
				PhotonMessage<Handshake> message = new PhotonMessage<>(messageId,
						userId, Message.Type.HANDSHAKE_MESSAGE, now, hs);
				log.trace("Sending friend request accept to {}", userId);
				return sendMessageInternal(message).compose(packetId -> context.onContext(message.getFuture())).compose(ack -> {
					request.accept(getUserId(), System.currentTimeMillis(), messageId);
					log.trace("Friend request accept sent to {}", userId);
					return context.onContext(repository.updateFriendRequestAccepted(userId, expectedMessageId,
							getUserId(), request.getAcceptedAt(), request.getUpdatedAt(), messageId)).compose(updated -> {
						if (updated) {
							return applyCachedFriendRequestDeliveryReceipt(messageId, userId).recover(e -> {
								log.error("Failed to apply cached delivery receipt for friend request accept {}", messageId, e);
								return context.succeededFuture();
							}).compose(vv -> {
								log.trace("Friend request accepted, adding to contacts");
								byte[] sk = selfContext.encrypt(sessionKey);
								return ensureFriendAdded(userId, sk, RECONCILE_ATTEMPTS);
							});
						}

						return context.onContext(repository.getFriendRequest(userId)).compose(current -> {
							// Another device of this user may have echoed an acceptance for the same
							// pending request before our PUBACK returned. Distinguish that case (where
							// we must still ensure the friend contact is added) from a removed,
							// direction-flipped, or replaced request.
							if (current == null || current.isOutgoing() || !current.isAccepted()
									|| !expectedMessageId.equals(((PhotonFriendRequest) current).getIncomingMessageId())) {
								log.warn("Friend request from {} changed before acceptance completed, skipping local update", userId);
								return context.succeededFuture();
							}

							log.trace("Concurrent accept echo observed for {}, ensuring friend contact is added", userId);
							byte[] sk = selfContext.encrypt(sessionKey);
							return ensureFriendAdded(userId, sk, RECONCILE_ATTEMPTS);
						});
					});
				});
			});
		});

		return ContextualFuture.ofCaller(context.context(), future);
	}

	private Future<Void> ensureFriendAdded(Id userId, byte[] encryptedSessionKey, int attempts) {
		return context.onContext(contact(userId)).compose(existingContact -> {
			if (existingContact != null && existingContact.getType() == Contact.Type.FRIEND)
				return context.succeededFuture();

			return addFriendInternal(userId, encryptedSessionKey, null).<Void>mapEmpty().recover(e -> {
				if (e instanceof ContactAlreadyExistsException || e instanceof RevisionOutdateException) {
					log.debug("Contact add for {} conflicted (attempts remaining: {}): {}",
							userId, attempts - 1, e.getMessage());
					return enqueueContactResync().compose(vv -> context.onContext(contact(userId))).compose(syncedContact -> {
						if (syncedContact != null && syncedContact.getType() == Contact.Type.FRIEND)
							return context.succeededFuture();

						if (attempts > 1)
							return ensureFriendAdded(userId, encryptedSessionKey, attempts - 1);

						return context.failedFuture(e);
					});
				}
				return context.failedFuture(e);
			});
		});
	}

	static Signature.KeyPair deriveFriendSessionKey(Signature.PrivateKey userKey, Id peerId, long createdAt) {
		byte[] userSeed = userKey.seed();
		byte[] subKey = null;
		byte[] sessionSeed = null;
		try {
			subKey = KeyDerivation.deriveKey(userSeed, 0L, FRIEND_ACCEPT_KDF_CONTEXT, KeyDerivation.MASTER_KEY_BYTES);
			byte[] createdAtBytes = ByteBuffer.allocate(Long.BYTES).putLong(createdAt).array();
			sessionSeed = Hash.sha256(subKey, peerId.bytesUnsafe(), createdAtBytes);
			return Signature.KeyPair.fromSeed(sessionSeed);
		} finally {
			Arrays.fill(userSeed, (byte) 0);
			if (subKey != null)
				Arrays.fill(subKey, (byte) 0);
			if (sessionSeed != null)
				Arrays.fill(sessionSeed, (byte) 0);
		}
	}

	@Override
	public ContextualFuture<Optional<FriendRequest>> getFriendRequest(Id userId) {
		Objects.requireNonNull(userId, "userId");
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), repository.getFriendRequest(userId).map(Optional::ofNullable));
	}

	@Override
	public ContextualFuture<List<FriendRequest>> getFriendRequests() {
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), repository.getFriendRequests());
	}

	@Override
	public ContextualFuture<Boolean> removeFriendRequest(Id userId) {
		Objects.requireNonNull(userId, "userId");
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), repository.removeFriendRequest(userId));
	}

	@Override
	public ContextualFuture<Boolean> removeFriendRequests(Collection<Id> userIds) {
		Objects.requireNonNull(userIds, "ids");
		runningCheck();

		if (userIds.isEmpty())
			return ContextualFuture.succeededFuture(false);

		return ContextualFuture.ofCaller(context.context(), repository.removeFriendRequests(userIds));
	}

	@Override
	public ContextualFuture<Void> clearFriendRequests() {
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), repository.clearFriendRequests());
	}

	private Future<Contact> addFriendInternal(Id id, byte[] sessionKey, @Nullable String remark) {
		return contact(id).compose(existing -> {
			// A user known only as an AUTO contact (one blocked at some point) becomes the friend in
			// place, keeping the remark, muted and blocked state set on them; anyone else is added.
			if (existing != null && existing.getType() == Contact.Type.AUTO) {
				Friend friend = new Friend(id, sessionKey, null,
						remark != null ? remark : existing.getRemark().orElse(null),
						existing.getTags().orElse(null), existing.isMuted(), existing.isBlocked(),
						existing.getCreatedAt(), System.currentTimeMillis(), 0);
				return addFriendInternal(friend, ContactMutation.update(contactsRevision, friend.toOpaque(selfContext)));
			}

			Friend friend = new Friend(id, sessionKey, remark);
			return addFriendInternal(friend, ContactMutation.add(contactsRevision, friend.toOpaque(selfContext)));
		});
	}

	private Future<Contact> addFriendInternal(Friend friend, ContactMutation mutation) {
		RpcCall<Integer> call = RpcCall.contactMutate(mutation);
		return sendRpcCall(homePeerId, call).compose(revision -> {
			Contact contact = friend.edit().setRevision(revision).build();
			return context.onContext(repository.putContact(revision, contact)).map(vv -> {
				advanceContactsRevision(revision);
				// A locally triggered add deliberately does NOT fire onContactAdded: that callback is
				// reserved for cross-device sync mutations, which raise it on the user's OTHER devices
				// (see applyContactMutation). The initiating device already has the contact - it is the
				// value this call resolves with - so notifying its own listeners here would be redundant.
				// The cache is still invalidated (as every other mutation path does) so subsequent reads
				// observe the newly added contact rather than a stale entry.
				contactCache.synchronous().invalidate(contact.getId());
				return contact;
			});
		});
	}

	@Override
	public ContextualFuture<Contact> addFriend(Id id, byte[] sessionKey, @Nullable String remark) {
		Objects.requireNonNull(id, "id");
		Objects.requireNonNull(sessionKey, "sessionKey");
		runningCheck();

		if (id.equals(getUserId()))
			return ContextualFuture.failedFuture(new IllegalArgumentException("Cannot add yourself as a friend"));

		return ContextualFuture.ofCaller(context.call(() -> {
			byte[] sk = selfContext.encrypt(sessionKey);
			return addFriendInternal(id, sk, remark);
		}));
	}

	@Override
	public ContextualFuture<Contact> blockUser(Id id) {
		Objects.requireNonNull(id, "id");
		runningCheck();

		if (id.equals(getUserId()))
			return ContextualFuture.failedFuture(new IllegalArgumentException("Cannot block yourself"));

		return ContextualFuture.ofCaller(context.call(() -> blockUserInternal(id)));
	}

	private Future<Contact> blockUserInternal(Id id) {
		return (Future<Contact>) contact(id).compose(existing -> {
			if (existing != null) {
				if (existing.getType() == Contact.Type.CHANNEL)
					return Future.failedFuture(new IllegalArgumentException("Not a user: " + id + " is a channel"));

				if (existing.isBlocked())
					return Future.succeededFuture(existing);

				// A contact already: blocking is the contact's own blocked state, updated and synced like
				// any other contact edit.
				PhotonContact blocked = existing.edit().setBlocked(true).build();
				ContactMutation mutation = ContactMutation.update(contactsRevision, blocked.toOpaque(selfContext));
				return sendRpcCall(homePeerId, RpcCall.contactMutate(mutation)).compose(revision -> {
					Contact updated = blocked.edit().setRevision(revision).build();
					return context.onContext(repository.putContacts(revision, List.of(updated))).map(vv -> {
						advanceContactsRevision(revision);
						contactCache.synchronous().invalidate(id);
						return updated;
					});
				});
			}

			// Not a contact: an AUTO contact carries the blocked state. It has no session key, so it can
			// never be mistaken for a friend, and it syncs to the user's other devices like any contact.
			long now = System.currentTimeMillis();
			AutoContact blocked = new AutoContact(id, null, null, null, false, true, now, now);
			ContactMutation mutation = ContactMutation.add(contactsRevision, blocked.toOpaque(selfContext));
			return sendRpcCall(homePeerId, RpcCall.contactMutate(mutation)).compose(revision ->
					context.onContext(repository.putContact(revision, blocked)).map(vv -> {
						advanceContactsRevision(revision);
						contactCache.synchronous().invalidate(id);
						return blocked;
					}));
		});
	}

	@Override
	public ContextualFuture<Channel> createChannel(Channel.Permission permission, String name, @Nullable String notice, boolean announce) {
		Objects.requireNonNull(permission, "permission");
		Objects.requireNonNull(name, "name");
		runningCheck();

		Signature.KeyPair sessionKeypair = Signature.KeyPair.random();
		Id sessionId = Id.of(sessionKeypair.publicKey().bytes());
		byte[] rawSessionKey = sessionKeypair.privateKey().bytes();

		return ContextualFuture.ofCaller(context.call(() -> {
			byte[] sessionKey = selfContext.encrypt(rawSessionKey);
			NewChannelInfo params = new NewChannelInfo(sessionId, sessionKey,
					permission, name, notice, announce);

			// 1. Request to create a channel
			RpcCall<ChannelInfo> createChannelCall = RpcCall.createChannel(params);
			return sendRpcCall(homePeerId, createChannelCall).compose(ci -> {
				// 2. Save the channel locally
				PhotonChannel channel = new PhotonChannel(ci.channelId(), sessionKey, ci.ownerId(), ci.permission(),
						ci.name(), ci.notice(), ci.announce(), ci.createdAt(), ci.updateAt());
				return context.onContext(repository.putContactLocally(channel)).compose(vv -> {
					if (!ci.members().isEmpty())
						return context.onContext(repository.putChannelMembers(channel.getId(), ci.members())).map(channel);
					else
						return context.succeededFuture(channel);
				});
			}).compose(ch -> {
				// 3. Add the channel as a new contact (sync cross all devices)
				ContactMutation mutation = ContactMutation.add(contactsRevision, ch.toOpaque(selfContext));
				RpcCall<Integer> addContactCall = RpcCall.contactMutate(mutation);
				return sendRpcCall(homePeerId, addContactCall).compose(revision -> {
					PhotonChannel channel = (PhotonChannel) ch.edit().setRevision(revision).build();
					return context.onContext(repository.putContacts(revision, List.of(channel))).map(vv -> {
						advanceContactsRevision(revision);
						return channel;
					});
				});
			});
		}));
	}

	@Override
	public ContextualFuture<Boolean> removeChannel(Id channelId) {
		Objects.requireNonNull(channelId, "channelId");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channelId).compose(channel -> {
					if (channel == null)
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					if (!channel.getOwnerId().equals(getUserId()))
						return context.failedFuture(new InsufficientPermissionException("Only the owner can delete the channel"));

					// 1. Request to delete the channel
					RpcCall<Void> deleteChannelCall = RpcCall.deleteChannel();
					return sendRpcCall(channelId, deleteChannelCall).compose(vv -> {
						// 2. Remove the channel from the contact list (sync cross all devices)
						ContactMutation mutation = ContactMutation.remove(contactsRevision, List.of(channelId));
						RpcCall<Integer> removeContactCall = RpcCall.contactMutate(mutation);
						return sendRpcCall(homePeerId, removeContactCall).compose(revision ->
								context.onContext(repository.removeContacts(revision, List.of(channelId))).map(ignored -> {
									advanceContactsRevision(revision);
									contactCache.synchronous().invalidate(channelId);
									return true;
								})
						);
					});
				})));
	}

	@Override
	public ContextualFuture<Channel> joinChannel(InviteTicket ticket) {
		Objects.requireNonNull(ticket, "ticket");
		if (!ticket.isGenuine())
			throw new IllegalArgumentException("Invalid ticket");
		if (ticket.isExpired())
			throw new IllegalArgumentException("Ticket has expired");
		if (ticket.isNamedTicket() && !ticket.getInvitee().map(invitee -> invitee.equals(getUserId())).orElse(false))
			throw new IllegalArgumentException("Only the invitee can join the channel");

		runningCheck();

		// 1. check the session key is valid
		final byte[] rawSessionKey;
		try {
			rawSessionKey = ticket.isNamedTicket() ?
					userIdentity.decrypt(ticket.getInviter(), ticket.getSessionKey()) :
					ticket.getSessionKey();
			Signature.KeyPair sessionKeypair = Signature.KeyPair.fromPrivateKey(rawSessionKey);
			Id sessionId = Id.of(sessionKeypair.publicKey().bytes());
			if (!ticket.getSessionId().equals(sessionId))
				return ContextualFuture.failedFuture("Invalid ticket: session key not valid");
		} catch (CryptoException e) {
			return ContextualFuture.failedFuture("Invalid session key");
		}

		return ContextualFuture.ofCaller(context.call(() -> {
			byte[] sessionKey = selfContext.encrypt(rawSessionKey);
			InviteTicket revisedTicket = ticket.revise(sessionKey);

			// 2. check if joined the channel already
			return channel(ticket.getChannelId()).compose(existing -> {
				if (existing == null || !existing.hasSessionKey())
					return context.succeededFuture();

				return existing.tryLoadMembers().compose(vv -> {
					if (existing.hasMember(getUserId()))
						return context.failedFuture(new AlreadyMemberException("Already joined the channel"));

					return context.succeededFuture();
				});
			}).compose(existing -> {
				// 3. request to join the channel
				RpcCall<ChannelInfo> joinChannelCall = RpcCall.joinChannel(revisedTicket);
				return sendRpcCall(ticket.getChannelId(), joinChannelCall).compose(ci -> {
					Objects.requireNonNull(ci.sessionKey(), "Invalid channel info: session key is missing");

					PhotonChannel channel = new PhotonChannel(ci.channelId(), ci.sessionKey(), ci.ownerId(), ci.permission(),
							ci.name(), ci.notice(), ci.announce(), ci.createdAt(), ci.updateAt());
					return context.onContext(repository.putContactLocally(channel)).compose(vv -> {
						if (!ci.members().isEmpty())
							return context.onContext(repository.putChannelMembers(channel.getId(), ci.members())).map(channel);
						else
							return context.succeededFuture(channel);
					});
				}).compose(ch -> {
					// 4. add the channel as a new contact (sync cross all devices)
					ContactMutation mutation = ContactMutation.add(contactsRevision, ch.toOpaque(selfContext));
					RpcCall<Integer> addContactCall = RpcCall.contactMutate(mutation);
					return sendRpcCall(homePeerId, addContactCall).compose(revision -> {
						PhotonChannel channel = (PhotonChannel) ch.edit().setRevision(revision).build();
						return context.onContext(repository.putContacts(revision, List.of(channel))).map(vv -> {
							advanceContactsRevision(revision);
							contactCache.synchronous().invalidate(channel.getId());
							return channel;
						});
					});
				});
			});
		}));
	}

	@Override
	public ContextualFuture<Boolean> leaveChannel(Id channelId) {
		Objects.requireNonNull(channelId, "channelId");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channelId).compose(channel -> {
					if (channel == null)
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					if (channel.getOwnerId().equals(getUserId()))
						return context.failedFuture(new InsufficientPermissionException("owner can not leave the channel"));

					RpcCall<Void> leaveChannelCall = RpcCall.leaveChannel();
					return sendRpcCall(channelId, leaveChannelCall).compose(vv -> {
						ContactMutation mutation = ContactMutation.remove(contactsRevision, List.of(channelId));
						RpcCall<Integer> removeContactCall = RpcCall.contactMutate(mutation);
						return sendRpcCall(homePeerId, removeContactCall).compose(revision ->
								context.onContext(repository.removeContacts(revision, List.of(channelId))).map(ignored -> {
									advanceContactsRevision(revision);
									contactCache.synchronous().invalidate(channelId);
									return true;
								})
						);
					});
				})));
	}

	@Override
	public ContextualFuture<InviteTicket> createInviteTicket(Id channelId, @Nullable Id invitee) {
		Objects.requireNonNull(channelId, "channelId");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channelId).compose(channel -> {
					if (channel == null)
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					return channel.tryLoadMembers().compose(vv -> {
						Optional<Channel.Member> om = channel.getMember(getUserId());
						if (om.isEmpty())
							return context.failedFuture(new InsufficientPermissionException("Not a member of the channel"));

						Channel.Member member = om.get();
						Channel.Permission permission = channel.getPermission();
						switch (permission) {
							case PUBLIC, MEMBER_INVITE -> {
								if (member.isBanned())
									return context.failedFuture(new InsufficientPermissionException("You are banned from the channel"));
							}

							case MODERATOR_INVITE -> {
								if (!member.isModerator() && !member.isOwner())
									return context.failedFuture(new InsufficientPermissionException("You are not a moderator of the channel"));
							}

							case OWNER_INVITE -> {
								if (!member.isOwner())
									return context.failedFuture(new InsufficientPermissionException("You are not the owner of the channel"));
							}
						}

						if (invitee != null && channel.hasMember(invitee))
							return context.failedFuture(new AlreadyMemberException("The invitee is already a member of the channel"));

						try {
							// TODO: why nonce is duplicated sometimes?
							selfContext.resetNonce();
							byte[] sk = selfContext.decrypt(channel.getSessionKey());
							Signature.KeyPair sessionKeypair = Signature.KeyPair.fromPrivateKey(sk);
							Id sessionId = Id.of(sessionKeypair.publicKey().bytes());

							if (invitee != null)
								sk = userIdentity.encrypt(invitee, sk);

							InviteTicket ticket = InviteTicket.create(userIdentity, channelId, sessionId, invitee,
									System.currentTimeMillis() + InviteTicket.DEFAULT_EXPIRATION, sk);
							return context.succeededFuture(ticket);
						} catch (CryptoException e) {
							return context.failedFuture("Invalid process session key: " + e.getMessage());
						}
					});
				})));
	}

	@Override
	public ContextualFuture<Void> transferChannelOwnership(Id channelId, Id newOwner) {
		Objects.requireNonNull(channelId, "channelId");
		Objects.requireNonNull(newOwner, "newOwner");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channelId).compose(channel -> {
					if (channel == null)
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					if (!channel.getOwnerId().equals(getUserId()))
						return context.failedFuture(new InsufficientPermissionException("not owner"));

					return channel.tryLoadMembers().compose(vv -> {
						Optional<Channel.Member> om = channel.getMember(newOwner);
						if (om.isEmpty())
							return context.failedFuture(new NotChannelMemberException("newOwner is not the member of channel"));
						if (om.get().isBanned())
							return context.failedFuture(new NotChannelMemberException("newOwner is banned from the channel"));

						RpcCall<Void> call = RpcCall.transferChannelOwnership(newOwner);
						return sendRpcCall(channelId, call).compose(vvv -> {
							Contact updatedChannel = channel.editChannel().setOwnerId(newOwner).build();
							return context.onContext(repository.putContactLocally(updatedChannel)).andThen(ar -> {
								contactCache.synchronous().invalidate(channelId);
							});
						});
					});
				})));
	}

	@Override
	public ContextualFuture<Void> rotateChannelSessionKey(Id channelId, Signature.@Nullable KeyPair sessionKeypair) {
		Objects.requireNonNull(channelId, "channelId");
		runningCheck();

		final Signature.KeyPair keypair = sessionKeypair != null ? sessionKeypair : Signature.KeyPair.random();

		return ContextualFuture.ofCaller(context.call(() ->
				getOrCreateConversation(channelId).compose(conv -> {
					if (!conv.isChannel())
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					PhotonChannel channel = (PhotonChannel) conv.getContact();
					if (!channel.getOwnerId().equals(getUserId()))
						return context.failedFuture(new InsufficientPermissionException("not owner"));

					final byte[] sessionKey;
					try {
						SessionContext sc = conv.getSessionContext();
						sessionKey = sc.getTxCryptoContext().encrypt(keypair.privateKey().bytes());
					} catch (CryptoException e) {
						return context.failedFuture(e);
					}

					Id sessionId = Id.of(keypair.publicKey().bytes());
					ChannelSessionKeyRotation params = new ChannelSessionKeyRotation(sessionId, sessionKey);
					RpcCall<Void> call = RpcCall.rotateChannelSessionKey(params);
					return sendRpcCall(channelId, call).compose(vv -> {
						Contact updatedChannel = channel.edit().setSessionKey(sessionKey).build();
						return context.onContext(repository.putContactLocally(updatedChannel));
					});
				})));
	}

	@Override
	public ContextualFuture<Void> updateChannelInfo(Channel channel) {
		Objects.requireNonNull(channel, "channel");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channel.getId()).compose(origin -> {
					if (origin == null)
						return context.failedFuture(new ChannelNotExistsException(channel.getId().toString()));

					if (channel == origin)
						return context.failedFuture(new IllegalStateException("Channel info not changed"));

					if (!origin.getOwnerId().equals(getUserId()))
						return context.failedFuture(new InsufficientPermissionException("not owner"));

					ObjectNode changes = Json.cborMapper().createObjectNode();
					if (channel.getPermission() != origin.getPermission())
						changes.put("p", channel.getPermission().value());
					if (!Objects.equals(channel.getName(), origin.getName()))
						changes.put("n", channel.getName().orElse(null));
					if (!Objects.equals(channel.getNotice(), origin.getNotice()))
						changes.put("nt", channel.getNotice().orElse(null));
					if (channel.isAnnounce() != origin.isAnnounce())
						changes.put("a", channel.isAnnounce());
					if (channel.getUpdatedAt() != origin.getUpdatedAt())
						changes.put("u", channel.getUpdatedAt());

					RpcCall<Void> call = RpcCall.updateChannelInfo(changes);
					return sendRpcCall(channel.getId(), call).compose(vv -> {
						contactCache.synchronous().invalidate(channel.getId());
						return context.onContext(repository.putContactLocally(channel));
					});
				})));
	}

	@Override
	public ContextualFuture<Void> setChannelMembersRole(Id channelId, Collection<Id> members, Channel.Role role) {
		Objects.requireNonNull(channelId, "channelId");
		Objects.requireNonNull(members, "members");
		Objects.requireNonNull(role, "role");
		if (members.isEmpty())
			throw new IllegalArgumentException("No members specified");
		if (role == Channel.Role.OWNER || role == Channel.Role.BANNED)
			throw new IllegalArgumentException("Role " + role + " is not allowed");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channelId).compose(channel -> {
					if (channel == null)
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					return channel.tryLoadMembers().compose(na -> {
						Optional<Channel.Member> om = channel.getMember(getUserId());
						if (om.isEmpty())
							return context.failedFuture(new InsufficientPermissionException("Not a member of the channel"));
						Channel.Member member = om.get();
						if (!member.isOwner() && !member.isModerator())
							return context.failedFuture(new InsufficientPermissionException("Not an owner or a moderator of the channel"));

						ChannelMembersRole params = new ChannelMembersRole(List.copyOf(members), role);
						RpcCall<List<Id>> call = RpcCall.updateChannelMembersRole(params);
						return sendRpcCall(channelId, call).compose(ids -> {
							channel.invalidateMembers();
							return context.onContext(repository.updateChannelMembersRole(channelId, ids, role)).mapEmpty();
						});
					});
				})));
	}

	@Override
	public ContextualFuture<Void> banChannelMembers(Id channelId, Collection<Id> members) {
		Objects.requireNonNull(channelId, "channelId");
		Objects.requireNonNull(members, "members");
		if (members.isEmpty())
			throw new IllegalArgumentException("No members specified");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channelId).compose(channel -> {
					if (channel == null)
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					return channel.tryLoadMembers().compose(na -> {
						Optional<Channel.Member> om = channel.getMember(getUserId());
						if (om.isEmpty())
							return context.failedFuture(new InsufficientPermissionException("Not a member of the channel"));
						Channel.Member member = om.get();
						if (!member.isOwner() && !member.isModerator())
							return context.failedFuture(new InsufficientPermissionException("Not an owner or a moderator of the channel"));

						RpcCall<List<Id>> call = RpcCall.banChannelMembers(members);
						return sendRpcCall(channelId, call).compose(banned -> {
							if (!banned.isEmpty()) {
								channel.invalidateMembers();
								return context.onContext(repository.updateChannelMembersRole(channelId, banned, Channel.Role.BANNED)).mapEmpty();
							} else {
								return context.succeededFuture();
							}
						});
					});
				})));
	}

	@Override
	public ContextualFuture<Void> unbanChannelMembers(Id channelId, Collection<Id> members) {
		Objects.requireNonNull(channelId, "channelId");
		Objects.requireNonNull(members, "members");
		if (members.isEmpty())
			throw new IllegalArgumentException("No members specified");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channelId).compose(channel -> {
					if (channel == null)
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					return channel.tryLoadMembers().compose(na -> {
						Optional<Channel.Member> om = channel.getMember(getUserId());
						if (om.isEmpty())
							return context.failedFuture(new InsufficientPermissionException("Not a member of the channel"));
						Channel.Member member = om.get();
						if (!member.isOwner() && !member.isModerator())
							return context.failedFuture(new InsufficientPermissionException("Not an owner or a moderator of the channel"));

						RpcCall<List<Id>> call = RpcCall.unbanChannelMembers(members);
						return sendRpcCall(channelId, call).compose(unbanned -> {
							if (!unbanned.isEmpty()) {
								channel.invalidateMembers();
								return context.onContext(repository.updateChannelMembersRole(channelId, unbanned, Channel.Role.MEMBER)).mapEmpty();
							} else {
								return context.succeededFuture();
							}
						});
					});
				})));
	}

	@Override
	public ContextualFuture<Void> removeChannelMembers(Id channelId, Collection<Id> members) {
		Objects.requireNonNull(channelId, "channelId");
		Objects.requireNonNull(members, "members");
		if (members.isEmpty())
			throw new IllegalArgumentException("No members specified");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				channel(channelId).compose(channel -> {
					if (channel == null)
						return context.failedFuture(new ChannelNotExistsException(channelId.toString()));

					return channel.tryLoadMembers().compose(na -> {
						Optional<Channel.Member> om = channel.getMember(getUserId());
						if (om.isEmpty())
							return context.failedFuture(new InsufficientPermissionException("Not a member of the channel"));
						Channel.Member member = om.get();
						if (!member.isOwner() && !member.isModerator())
							return context.failedFuture(new InsufficientPermissionException("Not an owner or a moderator of the channel"));

						RpcCall<List<Id>> call = RpcCall.removeChannelMembers(members);
						return sendRpcCall(channelId, call).compose(removed -> {
							if (!removed.isEmpty()) {
								channel.invalidateMembers();
								return context.onContext(repository.removeChannelMembers(channelId, removed)).mapEmpty();
							} else {
								return context.succeededFuture();
							}
						});
					});
				})));
	}

	@Override
	public ContextualFuture<Optional<Contact>> getContact(Id contactId) {
		Objects.requireNonNull(contactId, "contactId");
		runningCheck();
		return ContextualFuture.ofCaller(context.context(), contactCache.get(contactId).compose(c -> {
			if (c instanceof PhotonChannel ch)
				// TODO: should we call refreshChannel() here
				return ch.tryLoadMembers().map(v -> Optional.of(ch));

			return Future.succeededFuture(Optional.ofNullable(c));
		}));
	}

	@Override
	public ContextualFuture<List<Contact>> getContacts() {
		runningCheck();

		Future<List<Contact>> future = repository.getAllContacts().map(contacts -> {
			Map<Id, Contact> result = new LinkedHashMap<>();
			for (Contact c : contacts) {
				PhotonContact cached = contactCache.synchronous().asMap()
						.compute(c.getId(), (k, cc) -> cc != null ? cc : (PhotonContact) c);
				result.put(c.getId(), Objects.requireNonNull(cached));
			}

			// Return a **mutable** list
			return new ArrayList<>(result.values());
		});
		return ContextualFuture.ofCaller(context.context(), future);
	}

	@Override
	public ContextualFuture<Contact> updateContact(Contact contact) {
		Objects.requireNonNull(contact, "contact");
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() ->
				contact(contact.getId()).compose(origin -> {
					if (origin == null)
						return context.failedFuture(new ContactNotExistsException(contact.getId().toString()));

					if (contact == origin)
						return context.failedFuture(new IllegalStateException("Contact not changed"));

					if (contact.getRevision() < origin.getRevision())
						return context.failedFuture(new RevisionNotMonotonicException("Contact revision is outdate"));

					final PhotonContact updated;
					if (contact instanceof PhotonContact pc) {
						updated = pc;
					} else {
						updated = origin.edit()
								.setRemark(contact.getRemark().orElse(null))
								.setTags(contact.getTags().orElse(null))
								.setMuted(contact.isMuted())
								.setBlocked(contact.isBlocked())
								.build();
					}

					ContactMutation mutation = ContactMutation.update(contactsRevision, updated.toOpaque(selfContext));
					RpcCall<Integer> call = RpcCall.contactMutate(mutation);
					return sendRpcCall(homePeerId, call).compose(revision -> {
						Contact updatedContact = updated.edit().setRevision(revision).build();
						return context.onContext(repository.putContacts(revision, List.of(updatedContact))).map(vv -> {
							advanceContactsRevision(revision);
							contactCache.synchronous().invalidate(updated.getId());
							return updatedContact;
						});
					});
				})));
	}

	@Override
	public ContextualFuture<Boolean> removeContacts(Collection<Id> contactIds) {
		Objects.requireNonNull(contactIds, "contactIds");
		if (contactIds.isEmpty())
			throw new IllegalArgumentException("No contacts specified");
		runningCheck();

		List<Id> ids = List.copyOf(contactIds);
		return ContextualFuture.ofCaller(context.call(() -> removeContactsInternal(ids).map(true)));
	}

	private Future<Void> removeContactsInternal(List<Id> contactIds) {
		ContactMutation mutation = ContactMutation.remove(contactsRevision, contactIds);
		RpcCall<Integer> call = RpcCall.contactMutate(mutation);
		return sendRpcCall(homePeerId, call).compose(revision ->
				context.onContext(repository.removeContacts(revision, contactIds))
						.onSuccess(ignored -> advanceContactsRevision(revision))
						.mapEmpty()
				);
	}

	@Override
	public ContextualFuture<Void> clearContacts() {
		runningCheck();

		return ContextualFuture.ofCaller(context.call(() -> {
			ContactMutation mutation = ContactMutation.clear(contactsRevision);
			RpcCall<Integer> call = RpcCall.contactMutate(mutation);
			return sendRpcCall(homePeerId, call).compose(revision ->
					context.onContext(repository.clearContacts(revision))
							.onSuccess(ignored -> advanceContactsRevision(revision))
			);
		}));
	}

	private SessionContext sessionContextFactory(PhotonContact contact) {
		byte[] encryptedSessionKey = contact.getSessionKey();
		if (encryptedSessionKey == null)
			throw new IllegalStateException("INTERNAL ERROR: Contact has no session key");

		try {
			// TODO: check me!!! continuous create the SessionContext twice?
			selfContext.resetNonce();
			byte[] sessionKey = selfContext.decrypt(encryptedSessionKey);
			CryptoIdentity sessionIdentity = new CryptoIdentity(sessionKey);

			if (contact instanceof PhotonChannel)
				return SessionContext.forChannel(contact.getId(), userIdentity, sessionIdentity);
			else
				return SessionContext.forUser(contact.getId(), userIdentity, sessionIdentity);
		} catch (CryptoException e) {
			throw new IllegalStateException("INTERNAL ERROR: Failed to decrypt session key", e);
		}
	}

	Future<Void> stopInternal() {
		return context.call(() -> {
			cancelPeriodicTimer();
			cancelReconnectTimer();
			cancelReadinessWatchdog();
			this.connected = false;
			this.ready = false;

			return disconnect().transform(ar -> {
				failInflightMessages();
				earlyAcknowledgements.clear();
				earlyReceipts.synchronous().invalidateAll();
				relicChannelCache.synchronous().invalidateAll();
				selfContext.resetNonce();
				return context.onContext(repository.close()).transform(closeAr -> {
					if (ar.failed())
						return context.failedFuture(ar.cause());
					return closeAr.succeeded() ? context.succeededFuture() : context.failedFuture(closeAr.cause());
				});
			});
		});
	}

	private void cancelPeriodicTimer() {
		if (periodicTimer != NO_TIMER) {
			context.cancelTimer(periodicTimer);
			periodicTimer = NO_TIMER;
		}
	}

	private void cancelReconnectTimer() {
		if (reconnectTimer != NO_TIMER) {
			context.cancelTimer(reconnectTimer);
			reconnectTimer = NO_TIMER;
		}
	}

	private void scheduleReconnect(int generation, long delaySeconds) {
		cancelReconnectTimer();
		if (!isCurrentRun(generation))
			return;

		long delayMs = Math.max(1L, delaySeconds * 1000L);
		reconnectTimer = context.setTimer(delayMs, tid -> {
			reconnectTimer = NO_TIMER;
			if (!isCurrentRun(generation))
				return;
			connect(generation).onFailure(error -> {
				if (!isCurrentRun(generation))
					return;
				running.set(false);
				ConnectionException failure = error instanceof ConnectionException ce
						? ce
						: new ConnectionException(error);
				stopInternal().onComplete(ignored -> listeners.onConnectionFailed(failure));
			});
		});
	}

	private void periodicCheck(long timer) {
		contactCache.cleanUp();
		relicChannelCache.cleanUp();
		conversationCache.cleanUp();
		earlyReceipts.cleanUp();
	}

	private Future<PhotonConversation> getOrCreateConversation(Id id) {
		return conversationCache.get(id).compose(conv -> {
			if (conv != null)
				return Future.succeededFuture(conv);
			else
				return contact(id).compose(contact -> {
					if (contact == null)
						return Future.failedFuture(new ContactNotExistsException(id.toString()));

					// Prevents the race condition that could create duplicate Conversation instances for the same Contact.
					// noinspection SynchronizationOnLocalVariableOrMethodParameter
					synchronized (contact) { // contact object is **NOT** a local object
						PhotonConversation cached = conversationCache.synchronous().getIfPresent(id);
						if (cached != null)
							return Future.succeededFuture(cached);

						PhotonConversation c = new PhotonConversation(contact, this::sessionContextFactory);
						conversationCache.synchronous().asMap().compute(id, (k, v) -> c);
						return Future.succeededFuture(c);
					}
				});
		});
	}

	private Future<@Nullable PhotonContact> contact(Id id) {
		return contactCache.get(id).<@Nullable PhotonContact>map(contact -> contact);
	}

	private Future<@Nullable PhotonChannel> channel(Id id) {
		return contactCache.get(id)
				.<@Nullable PhotonChannel>map(contact -> contact instanceof PhotonChannel channel ? channel : null);
	}

	private Future<Void> refreshChannel(PhotonChannel channel) {
		final Id channelId = channel.getId();

		RpcCall<ChannelInfo> call = RpcCall.getChannelInfo();
		return sendRpcCall(channelId, call).compose(ci -> {
			PhotonChannel updatedChannel = new PhotonChannel(channelId, channel.getSessionKey(), ci.ownerId(), ci.permission(),
					ci.name(), ci.notice(), ci.announce(), channel.getRemark().orElse(null),
					channel.getTags().orElse(null), channel.isMuted(),
					channel.isBlocked(), ci.createdAt(), ci.updateAt(), channel.getRevision());
			return context.onContext(repository.putContactLocally(updatedChannel)).compose(vv ->
					context.onContext(repository.refillChannelMembers(channelId, ci.members())).andThen(ar ->
							contactCache.synchronous().invalidate(channelId)
					)
			);
		});
	}

	private <R> Future<R> sendRpcCall(Id recipient, RpcCall<R> call) {
		inflightRpcCalls.put(call.getId(), call);
		long now = originTimestamp();
		Id messageId = DeviceOriginated.generateId(getDeviceId(), now);
		PhotonMessage<RpcRequest> message = new PhotonMessage<>(messageId, recipient, Message.Type.CONTROL_MESSAGE, now, call.getRequest());
		log.debug("Sending RPC call {}:{} to {} ...", call.getId(), call.getMethod(), recipient);
		return sendMessageInternal(message)
				// Stage 1: the RPC request could not even be sent - drop the pending call now,
				// otherwise it would leak in inflightRpcCalls, then propagate the failure.
				.recover(error -> {
					inflightRpcCalls.remove(call.getId());
					log.error("Send RPC call {}:{} failed", call.getId(), call.getMethod(), error);
					return Future.failedFuture(error);
				})
				// Stage 2: request sent successfully - await the response future. If the call
				// later fails (timeout or RPC error), drop the pending call. The success path
				// removes it when the matching response arrives (see onResponse).
				.compose(packetId -> {
					message.getFuture().onFailure(call::fail);
					return (Future<R>) context.onContext(call.getFuture())
							.onFailure(e -> inflightRpcCalls.remove(call.getId()));
				});
	}

	protected Future<Message> sendMessage(Message message) {
		@SuppressWarnings("unchecked")
		PhotonMessage<MessageContent> msg = (PhotonMessage<MessageContent>) message;
		msg.setConversationId(msg.getRecipient());
		msg.setFrom(getUserId());

		return context.call(() -> context.onContext(repository.putMessage(msg))
				.compose(vv -> sendMessageInternal(msg))
				.compose(packetId -> context.onContext(msg.getFuture()))
				.compose(vv -> context.onContext(repository.updateMessageSentTime(msg)))
				.compose(vv -> getOrCreateConversation(msg.getRecipient()).map(conv -> {
					conv.update(msg);
					return msg;
				})));
	}

	private Future<Integer> sendMessageInternal(PhotonMessage<?> message) {
		// the input message is immutable, so we should not modify it

		// encrypt message payload for the recipient
		return encryptMessage(message).compose(encrypted -> {
			// Clear the sender ID; the server will inject the authoritative ID
			// to ensure message integrity and prevent spoofing.
			encrypted.setFrom(null);

			// encrypt the whole message for transmission
			byte[] mqttPayload = serviceContext.encrypt(encrypted.serialize());
			Buffer buffer = Buffer.buffer(mqttPayload);
			message.prepareForSending(context);
			// The transport can drop between the caller's send() and here (a reconnect is in
			// progress). Publishing on a disconnected MqttClient dereferences a null socket and
			// throws a low-level NullPointerException; fail with a typed, retryable error instead so
			// callers can surface a clean "not connected" message and retry once reconnected.
			MqttClient mqttClient = this.mqttClient;
			if (mqttClient == null || !mqttClient.isConnected())
				return Future.failedFuture(new NotConnectedException("Not connected to the messaging service"));
			// Workaround for a Vert.x MQTT design issue: when the internal connection is unavailable,
			// MqttClient.publish() should return a failed future, but instead it dereferences a null
			// NetSocketInternal and throws a NullPointerException. isConnected() can also still report
			// true while that socket is being torn down, so the NPE can surface either synchronously
			// (before publish() returns) or asynchronously (the returned future fails). Translate both
			// into a clean, retryable NotConnectedException rather than leaking a raw NPE to the UI.
			// Remove once the upstream Vert.x behaviour is fixed to return a failed future.
			Future<Integer> published;
			try {
				published = mqttClient.publish(Topic.DEVICE_OUTBOX.toString(), buffer, MqttQoS.AT_LEAST_ONCE, false, false);
			} catch (Exception e) {
				return Future.failedFuture(new NotConnectedException("Not connected to the messaging service"));
			}
			return context.onContext(published).compose(packetId -> {
				if (this.mqttClient != mqttClient) {
					message.failed(new NotConnectedException("Connection lost before the message was acknowledged"));
					return Future.succeededFuture(packetId);
				}

				log.debug("Sending message {} to {}, packetId {} ...", message.getId(), message.getRecipient(), packetId);
				MqttPubAckReasonCode earlyAck = earlyAcknowledgements.remove(packetId);
				if (earlyAck != null)
					completePublish(message, earlyAck);
				else if (!mqttClient.isConnected())
					message.failed(new NotConnectedException("Connection lost before the message was acknowledged"));
				else
					inflightMessages.put(packetId, message);
				return Future.succeededFuture(packetId);
			}).onFailure(error -> log.error("Send message {} to {} failed", message.getId(), message.getRecipient(), error))
					.recover(cause -> cause instanceof NullPointerException
					? Future.failedFuture(new NotConnectedException("Not connected to the messaging service"))
					: Future.failedFuture(cause));
		});
	}

	private Future<BytesMessage> encryptMessage(PhotonMessage<?> message) {
		final byte[] payload;
		try {
			payload = message.getPayloadAsBytes();
		} catch (Exception e) {
			return Future.failedFuture(e);
		}

		if (payload.length == 0)
			return Future.succeededFuture(BytesMessage.dup(message, payload));

		return switch (message.getType()) {
			case CONTENT_MESSAGE -> getOrCreateConversation(message.getConversationIdOrThrow()).compose(conv -> {
				try {
					SessionContext sc = conv.getSessionContext();
					byte[] encryptedPayload = sc.getTxCryptoContext().encrypt(payload);
					return Future.succeededFuture(BytesMessage.dup(message, encryptedPayload));
				} catch (CryptoException e) {
					return Future.failedFuture(e);
				}
			});

			case CONTROL_MESSAGE -> {
				if (message.getRecipient().equals(homePeerId)) {
					// Optimization: When sending to the home peer, the message body and envelope
					// share the same CryptoContext. Explicit body encryption is skipped here
					// because it would be redundant; the envelope encryption provides
					// the necessary security for the entire payload.
					yield Future.succeededFuture(BytesMessage.dup(message, payload));
				} else {
					try {
						byte[] encryptedPayload = userIdentity.encrypt(message.getRecipient(), payload);
						yield Future.succeededFuture(BytesMessage.dup(message, encryptedPayload));
					} catch (CryptoException e) {
						yield Future.failedFuture(e);
					}
				}
			}

			case STATE_MESSAGE -> {
				log.error("INTERNAL ERROR: messaging client is not supposed to send state messages");
				yield Future.failedFuture(new IllegalStateException("INTERNAL ERROR: messaging client is not supposed to send state messages"));
			}

			case HANDSHAKE_MESSAGE -> {
				try {
					byte[] encryptedPayload = userIdentity.encrypt(message.getRecipient(), payload);
					yield Future.succeededFuture(BytesMessage.dup(message, encryptedPayload));
				} catch (CryptoException e) {
					yield Future.failedFuture(e);
				}
			}
		};
	}

	private Future<BytesMessage> checkAndDecryptMessage(BytesMessage message) {
		final byte[] payload = message.getPayload();
		if (payload.length == 0)
			return Future.succeededFuture(message);

		final Id recipient = message.getRecipient();
		final Id from = message.getFromOrThrow();
		final Id conversationId = message.getConversationIdOrThrow();

		Message.Type type = message.getType();
		return switch (type) {
			case CONTENT_MESSAGE -> contact(conversationId).compose(contact -> {
				if (contact == null) {
					log.error("Received a {} from unknown contact {}, ignored", type, from);
					return Future.failedFuture("Received a message from unknown contact");
				}

				if (contact.isBlocked()) {
					log.debug("Received a {} from blocked contact {}, ignored", type, from);
					return Future.failedFuture("Received a message from blocked contact");
				}

				if (contact.getType() == Contact.Type.AUTO) {
					// Known (e.g. blocked once) but not a friend: there is no conversation with them.
					log.debug("Received a {} from {} who is not a friend, ignored", type, from);
					return Future.failedFuture("Received a message from a user who is not a friend");
				}

				// A blocked user's messages in a channel are still delivered: the channel is a shared
				// conversation, and dropping one member's messages would leave holes (replies without
				// what they answer) and a view that differs from the other members'.
				return getOrCreateConversation(conversationId).compose(conv -> {
					try {
						SessionContext sc = conv.getSessionContext();
						CryptoContext ctx = from.equals(getUserId()) ? sc.getTxCryptoContext() : sc.getRxCryptoContext(from);
						byte[] decryptedPayload = ctx.decrypt(payload);
						return Future.succeededFuture(BytesMessage.dup(message, decryptedPayload));
					} catch (CryptoException e) {
						log.error("Decrypt {} from {} failed", type, from, e);
						return Future.failedFuture(e);
					}
				});
			});

			case CONTROL_MESSAGE, STATE_MESSAGE -> {
				// from the home peer, the payload is not encrypted
				if (from.equals(homePeerId))
					yield Future.succeededFuture(message);

				if (recipient.equals(getUserId())) {
					// channel to user RPC responses or notifications
					try {
						byte[] decryptedPayload = userIdentity.decrypt(from, payload);
						yield Future.succeededFuture(BytesMessage.dup(message, decryptedPayload));
					} catch (CryptoException e) {
						log.error("Decrypt {} from {} failed", type, from, e);
						yield Future.failedFuture(e);
					}
				} else {
					// channel broadcast notifications
					yield channel(recipient).compose(channel -> {
						if (channel == null) {
							log.warn("Received a {} from unknown channel {}, ignored", type, recipient);
							return Future.failedFuture("Received a message from unknown channel");
						}

						if (channel.isBlocked()) {
							log.debug("Received a {} from blocked channel {}, ignored", type, recipient);
							return Future.failedFuture("Received a message from blocked channel");
						}

						return getOrCreateConversation(conversationId).compose(conv -> {
							try {
								SessionContext sc = conv.getSessionContext();
								CryptoContext ctx = sc.getRxCryptoContext();
								byte[] decryptedPayload = ctx.decrypt(payload);
								return Future.succeededFuture(BytesMessage.dup(message, decryptedPayload));
							} catch (CryptoException e) {
								log.error("Decrypt {} from channel {} failed", type, recipient, e);
								return Future.failedFuture(e);
							}
						});
					});
				}
			}

			case HANDSHAKE_MESSAGE -> {
				try {
					Id id = from.equals(getUserId()) ? recipient : from;
					byte[] decryptedPayload = userIdentity.decrypt(id, payload);
					yield Future.succeededFuture(BytesMessage.dup(message, decryptedPayload));
				} catch (CryptoException e) {
					log.error("Decrypt {} from {} failed", type, from, e);
					yield Future.failedFuture(e);
				}
			}
		};
	}

	private Future<Void> resolvePeer(int generation) {
		if (config.getServiceEndpoint() == null) {
			Node node = Objects.requireNonNull(this.node, "INTERNAL ERROR: inconsistent state - node not initialized");
			log.info("Looking up service peer {} ...", config.getServicePeerId());
			return context.toFuture(node.findPeer(config.getServicePeerId())).compose(p -> {
				if (!isCurrentRun(generation))
					return context.succeededFuture();

				if (p.isEmpty()) {
					log.error("Service peer not found {}", config.getServicePeerId());
					return context.failedFuture("Service peer not found: " + config.getServicePeerId());
				}

				PeerInfo peer = p.get();
				URI uri = URI.create(peer.getEndpoint());
				if (!uri.isAbsolute() || uri.getHost() == null || uri.getScheme() == null ||
						uri.getPort() <= 0 || uri.getPort() > 65535 ||
						(!uri.getScheme().equals("mqtt") && !uri.getScheme().equals("mqtts"))) {
					log.error("Service peer endpoint {} is invalid", peer.getEndpoint());
					return context.failedFuture("Service peer endpoint is invalid: " + peer.getEndpoint());
				}

				serviceEndpoint = uri;
				return context.succeededFuture();
			});
		} else {
			serviceEndpoint = config.getServiceEndpoint();
			return context.succeededFuture();
		}
	}

	private String getPassword() {
		byte[] nonce = Random.randomBytesSecure(16);
		byte[] deviceSig = deviceIdentity.sign(nonce);

		byte[] password = new byte[nonce.length + deviceSig.length];
		System.arraycopy(nonce, 0, password, 0, nonce.length);
		System.arraycopy(deviceSig, 0, password, nonce.length, deviceSig.length);
		return Base58.encode(password);
	}

	private int getRetryInterval() {
		if (failures == 0)
			return 0; // no delay
		else if (failures <= 6)
			return (1 << failures); // 2 ~ 64 seconds retry interval
		else if (failures <= 20)
			return 300; // 5 minutes retry interval
		else
			return 600; // 10 minutes retry interval
	}

	private Future<Void> connect(int generation) {
		if (!isCurrentRun(generation))
			return context.succeededFuture();

		log.info("Connecting ...");
		listeners.onConnecting();

		return resolvePeer(generation).compose(v -> {
			if (!isCurrentRun(generation))
				return context.succeededFuture();

			return context.onContext(repository.getContactsRevision()).compose(revision -> {
				if (!isCurrentRun(generation))
					return context.succeededFuture();

				log.info("Current client contacts revision: {}", revision);

				contactsRevision = revision;
				contactSyncGeneration++;
				contactSyncChain = context.succeededFuture();

				MqttClientOptions options = new MqttClientOptions()
						.setAutoGeneratedClientId(false)
						.setClientId(getDeviceId().toBase58String())
						.setUsername(getUserId().toBase58String())
						.setPassword(getPassword())
						// Sized to carry a one-minute inline voice note (~120-150 KB Opus/Ogg) in a single
						// message, with headroom for the envelope. This bounds what a client will both send
						// and receive, so every client must share this cap; a smaller-cap receiver would
						// drop a larger inbound publish. Still well under the service max message size (2 MB).
						.setMaxMessageSize(256 * 1024)
						.setReceiveBufferSize(264 * 1024)
						// Keep the link warm well inside the broker's keep-alive grace (1.5x the interval).
						// The connection was being dropped ~90s after connect (== 1.5 x 60s) whenever it went
						// idle, i.e. the broker timed us out before a PINGREQ was due; a shorter interval with
						// auto-ping explicitly enabled keeps an otherwise-idle session alive.
						.setKeepAliveInterval(30)
						.setAutoKeepAlive(true)
						// Bound the wait for a publish acknowledgement. Vert.x leaves this disabled by
						// default, which means a QoS-1 publish whose PUBACK never arrives would leave the
						// send pending forever. A dropped connection is already handled (onClose fails the
						// in-flight messages); this covers the case with no close to react to - a link that
						// stalls with the socket still open, which a mobile TCP stack can take minutes to
						// notice and which no PINGRESP timeout catches either.
						.setAckTimeout(ACK_TIMEOUT)
						.setHostnameVerificationAlgorithm("")
						.setCleanSession(false);
				options.setVersion(MqttVersion.MQTT_5.protocolLevel());
				// Keep the session until Photon expires it under its own retention policy.
				options.setSessionExpireInterval(0xFFFFFFFFL);
				options.setAutoServerRedirect(false);

				URI serviceEndpoint = Objects.requireNonNull(this.serviceEndpoint, "INTERNAL ERROR: inconsistent state - serviceEndpoint not initialized");
				if (Objects.equals("mqtts", serviceEndpoint.getScheme())) {
					options.setSsl(true)
							.setEnabledSecureTransportProtocols(Set.of("TLSv1.2", "TLSv1.3"))
							.setTrustOptions(TrustOptions.wrap(new HybridTrustManager(homePeerId.toString(), homePeerId.bytesUnsafe())));
				}

				MqttClient client = MqttClient.create(context.vertx(), options);
				this.connectingClient = client;
				client.closeHandler((v2) -> onClose(generation, client))
						.subscribeCompletionHandler(m -> onSubscribeCompletion(generation, m))
						.publishHandler(this::onPublish)
						.publishAckMessageHandler(ack -> onPublishAcknowledged(client, ack))
						.publishCompletionExpirationHandler(packetId -> onPublishCompletionExpiration(client, packetId))
						.unsubscribeCompletionHandler(this::onUnsubscribeCompletion)
						.exceptionHandler((e) -> log.error("Messaging client error", e));

				Map<String, String> connectProperties = Map.of("contactsRevision", Integer.toString(revision));
				return context.onContext(client.connect(serviceEndpoint.getPort(), serviceEndpoint.getHost(),
						null, connectProperties)).compose(ack -> {
					if (!isCurrentRun(generation)) {
						if (this.connectingClient == client)
							this.connectingClient = null;
						client.closeHandler(null);
						return client.isConnected() ? context.onContext(client.disconnect()).otherwiseEmpty() : context.succeededFuture();
					}

					log.info("Connected to the messaging server {} @ {}", homePeerId, serviceEndpoint);
					// Start the readiness watchdog now that the connection is established: the whole
					// subscription-setup + contact-sync exchange must complete within the window, else the
					// channel is half-open and we reconnect (see armReadinessWatchdog).
					armReadinessWatchdog(generation, client);
					Map<String, Integer> topics = Map.of(
							Topic.USER_INBOX.toString(), MqttQoS.AT_LEAST_ONCE.value(),
							Topic.USER_OUTBOX.toString(), MqttQoS.AT_LEAST_ONCE.value(),
							Topic.DEVICE_INBOX.toString(), MqttQoS.AT_LEAST_ONCE.value());
					return context.onContext(client.subscribe(topics)).compose(pid -> {
						if (this.connectingClient == client)
							this.connectingClient = null;
						if (!isCurrentRun(generation)) {
							cancelReadinessWatchdog();
							client.closeHandler(null);
							return client.isConnected() ? context.onContext(client.disconnect()).otherwiseEmpty() : context.succeededFuture();
						}

						log.info("Subscribing the messages...");
						this.failures = 0;
						this.mqttClient = client;
						return context.succeededFuture();
					}, error -> {
						if (this.connectingClient == client)
							this.connectingClient = null;
						// This branch already drives its own reconnect, so drop the readiness watchdog armed
						// at CONNACK to avoid a second, racing reconnect.
						cancelReadinessWatchdog();

						if (isCurrentRun(generation)) {
							this.failures++;
							long delay = getRetryInterval();
							log.warn("Failed to subscribe to the messaging server {} @ {}, will retry in {} seconds...",
									homePeerId, serviceEndpoint, delay);
							scheduleReconnect(generation, delay);
						} else {
							log.warn("Failed to subscribe to the messaging server {} @ {}", homePeerId, serviceEndpoint);
						}

						return context.succeededFuture();
					});
				}, error -> {
					if (this.connectingClient == client)
						this.connectingClient = null;
					if (!isCurrentRun(generation))
						return context.succeededFuture();

					// A rejected CONNACK fails the connect() future (Vert.x MqttClientImpl.handleConnack).
					// For unrecoverable rejections, fail terminally and skip the retry loop.
					Optional<Future<Void>> terminal = terminalConnectionFailure(error);
					if (terminal.isPresent())
						return terminal.get();

					this.failures++;

					if (isCurrentRun(generation)) {
						long delay = getRetryInterval();
						log.warn("Failed to connect to the messaging server {} @ {}, will retry in {} seconds...",
								homePeerId, serviceEndpoint, delay);
						scheduleReconnect(generation, delay);
					} else {
						log.warn("Failed to connect to the messaging server {} @ {}", homePeerId, serviceEndpoint);
					}

					return context.succeededFuture();
				});
			});
		});
	}

	/**
	 * Maps an unrecoverable MQTT connection rejection to a terminal failed future so the caller
	 * stops the retry loop and surfaces the failure to the application. Returns an empty optional
	 * for recoverable or unknown errors (for example CONNECTION_REFUSED_SERVER_UNAVAILABLE), which
	 * the caller should retry.
	 */
	private Optional<Future<Void>> terminalConnectionFailure(Throwable error) {
		if (!(error instanceof MqttConnectionException mce))
			return Optional.empty();

		MqttConnectReturnCode rc = mce.code();
		switch (rc) {
			case CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION, CONNECTION_REFUSED_UNSUPPORTED_PROTOCOL_VERSION -> {
				log.error("Connection refused: unacceptable protocol version", error);
				return Optional.of(Future.failedFuture(new ConnectionException(
						ConnectionException.Reason.UNACCEPTABLE_PROTOCOL_VERSION,
						"Connection refused: unacceptable protocol version", error)));
			}
			case CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD, CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD -> {
				log.error("Connection refused: invalid client credentials", error);
				return Optional.of(Future.failedFuture(new ConnectionException(
						ConnectionException.Reason.INVALID_CREDENTIALS,
						"Connection refused: invalid client credentials", error)));
			}
			case CONNECTION_REFUSED_NOT_AUTHORIZED, CONNECTION_REFUSED_NOT_AUTHORIZED_5 -> {
				log.error("Connection refused: client not authorized", error);
				return Optional.of(Future.failedFuture(new ConnectionException(
						ConnectionException.Reason.NOT_AUTHORIZED,
						"Connection refused: client not authorized", error)));
			}
			case CONNECTION_REFUSED_QUOTA_EXCEEDED -> {
				log.error("Connection refused: session limit exceeded", error);
				return Optional.of(Future.failedFuture(new ConnectionException(
						ConnectionException.Reason.SESSION_LIMIT_EXCEEDED,
						"Connection refused: session limit exceeded", error)));
			}
			default -> {
				return Optional.empty();
			}
		}
	}

	private Future<Void> disconnect() {
		MqttClient client = this.mqttClient;
		MqttClient connecting = this.connectingClient;
		this.mqttClient = null;
		this.connectingClient = null;

		Future<Void> active = (client != null && client.isConnected())
				? context.onContext(client.disconnect())
				: context.succeededFuture();

		if (connecting != null && connecting != client && connecting.isConnected()) {
			connecting.closeHandler(null);
			Future<Void> pending = context.onContext(connecting.disconnect()).otherwiseEmpty();
			return active.transform(ar -> pending.transform(ignored ->
					ar.succeeded() ? context.succeededFuture() : context.failedFuture(ar.cause())));
		}

		return active;
	}

	// Arm the readiness watchdog as soon as the MQTT connection is established (CONNACK), NOT on the
	// SUB/SUBACK: subscription setup and the contact-sync push both happen within this window, and on
	// a resumed session the push can even precede the SUBACK. Readiness is the mandatory startup
	// contact-sync ([ready]); if it has not arrived by the timeout the channel is half-open, so force
	// a reconnect on [client] (its close handler -> onClose() schedules a fresh reconnect, on which the
	// service re-runs the subscription setup and re-pushes contact-sync). Arming with the connection's
	// own client makes recovery work even if the SUBACK never lands and [mqttClient] was never set.
	private void armReadinessWatchdog(int generation, MqttClient client) {
		cancelReadinessWatchdog();
		readinessWatchdogTimer = context.setTimer(READINESS_WATCHDOG_TIMEOUT_MS, tid -> {
			readinessWatchdogTimer = NO_TIMER;
			if (!isCurrentRun(generation) || ready)
				return;

			log.warn("Connected to {} but the startup contact sync did not arrive within {} ms; the "
					+ "channel looks half-open, forcing a reconnect to re-trigger the sync",
					homePeerId, READINESS_WATCHDOG_TIMEOUT_MS);
			if (client.isConnected())
				client.disconnect();
		});
	}

	private void cancelReadinessWatchdog() {
		if (readinessWatchdogTimer != NO_TIMER) {
			context.cancelTimer(readinessWatchdogTimer);
			readinessWatchdogTimer = NO_TIMER;
		}
	}

	private void onClose(int generation, MqttClient client) {
		if (generation != runGeneration || (this.mqttClient != null && this.mqttClient != client))
			return;
		if (this.mqttClient == client)
			this.mqttClient = null;

		log.debug("Disconnected from the messaging server {} @ {}", homePeerId, serviceEndpoint);

		this.connected = false;
		this.ready = false;
		cancelReadinessWatchdog();
		failInflightMessages();

		listeners.onDisconnected();

		if (!isCurrentRun(generation)) {
			log.info("Disconnected");
		} else {
			this.failures++;
			int delay = getRetryInterval();
			log.warn("Connection lost, will try to reconnect in {} seconds...", delay);
			scheduleReconnect(generation, delay);
		}
	}

	private void onSubscribeCompletion(int generation, MqttSubAckMessage m) {
		if (!isCurrentRun(generation))
			return;

		List<Integer> grantedQoSLevels = m.grantedQoSLevels();
		log.debug("Subscription complete:\n\t{} - {}\n\t{} - {}\n\t{} - {}",
				Topic.USER_INBOX, grantedQoSLevels.get(0),
				Topic.USER_OUTBOX, grantedQoSLevels.get(1),
				Topic.DEVICE_INBOX, grantedQoSLevels.get(2));

		log.info("Subscribe topics success");
		log.info("Client connected to the messaging server");
		this.connected = true;
		listeners.onConnected();
	}

	private void onUnsubscribeCompletion(int packetId) {
		// nothing to do
	}

	/**
	 * Fails every message that was published but not yet acknowledged, because the connection carrying
	 * it is gone.
	 * <p>
	 * Without this a send could hang indefinitely: a message is only completed by the broker's
	 * acknowledgement, and an acknowledgement for a connection that no longer exists is never coming.
	 * The caller would sit on a future that neither succeeds nor fails - a message stuck "sending"
	 * forever, with no failure to report and nothing to retry. A publish that the broker did receive
	 * before the drop is redelivered by the session anyway, so failing here at worst asks the caller to
	 * re-send something that also went through; leaving it pending has no upside at all.
	 */
	private void failInflightMessages() {
		if (inflightMessages.isEmpty() && earlyAcknowledgements.isEmpty())
			return;

		log.debug("Failing {} in-flight message(s) on disconnect", inflightMessages.size());
		// Drain first: failing a message runs the caller's handlers, which may send again.
		List<PhotonMessage<?>> pending = new ArrayList<>(inflightMessages.values());
		inflightMessages.clear();
		earlyAcknowledgements.clear();
		for (PhotonMessage<?> message : pending)
			message.failed(new NotConnectedException("Connection lost before the message was acknowledged"));
	}

	private void onPublishAcknowledged(MqttClient client, MqttPubAckMessage ack) {
		if (this.mqttClient != client)
			return;

		int packetId = ack.messageId();
		log.trace("Received PUBACK for packetId {} with reason {}", packetId, ack.code());
		PhotonMessage<?> message = inflightMessages.remove(packetId);
		if (message == null) {
			earlyAcknowledgements.put(packetId, ack.code());
			return;
		}

		completePublish(message, ack.code());
	}

	private void completePublish(PhotonMessage<?> message, MqttPubAckReasonCode code) {
		if (code.isError()) {
			message.failed(new PublishRejectedException(message.getId(), code));
		} else {
			message.sent();
		}
	}

	private static final class PublishRejectedException extends MessagingException {
		private static final long serialVersionUID = 1L;

		private PublishRejectedException(Id messageId, MqttPubAckReasonCode code) {
			super("Broker rejected message " + messageId + " with PUBACK " + code);
		}
	}

	private void onPublishCompletionExpiration(MqttClient client, int packetId) {
		if (this.mqttClient != client)
			return;

		log.trace("Received publish completion expiration for packetId {}", packetId);

		PhotonMessage<?> message = inflightMessages.remove(packetId);
		if (message == null) {
			// noinspection LoggingSimilarMessage
			log.error("INTERNAL ERROR: no message associated with packet {}", packetId);
			return;
		}

		// Sent message failed, remove it from the sending messages
		message.failed(new MessageTimeoutException("Get message ACK timeout"));
	}

	private void onPublish(MqttPublishMessage mm) {
		final String topicName = mm.topicName();
		final BytesMessage received;

		log.trace("Received message on topic {}, packetId {}, dup {}", topicName, mm.messageId(), mm.isDup());

		try {
			// decrypt the message envelope
			final byte[] mqttPayload = serviceContext.decrypt(mm.payload().getBytes());
			received = BytesMessage.parse(mqttPayload);
			received.received();

			log.debug("Got message {}:{} from {} to {} on topic {}, packetId: {}, dup: {}",
					received.getId(), received.getType(), received.getFrom(), received.getRecipient(), topicName, mm.messageId(), mm.isDup());

			final Id recipient = received.getRecipient();
			final Id from = received.getFromOrThrow();
			final Message.Type mt = received.getType();
			final Topic topic = Topic.of(topicName);
			switch (topic) {
				case USER_INBOX -> {
					if (mt == Message.Type.CONTROL_MESSAGE) {
						log.warn("Received a {} from user inbox, ignored", mt);
						return;
					}

					final Id conversationId = recipient.equals(getUserId()) ? from : recipient;
					received.setConversationId(conversationId);
				}
				case USER_OUTBOX -> {
					if (mt == Message.Type.CONTROL_MESSAGE) {
						log.warn("Received a {} from user outbox, ignored", mt);
						return;
					}
					received.setConversationId(recipient);
				}
				case DEVICE_INBOX -> {
					if (mt != Message.Type.CONTROL_MESSAGE) {
						log.warn("Received a {} from device inbox, ignored", mt);
						return;
					}
					received.setConversationId(from);
				}
				default -> {
					log.warn("Received a {} from unknown topic {}, ignored", mt, topic);
					return;
				}
			}

			checkAndDecryptMessage(received).compose(message ->
					switch (topic) {
						case USER_INBOX -> processInboxMessage(message);
						case USER_OUTBOX -> processingOutboxMessage(message);
						case DEVICE_INBOX -> processDeviceInboxMessage(message);
						default -> {
							log.warn("Received a {} from DEVICE OUTBOX, ignored", mt);
							yield Future.succeededFuture();
						}
					}
			).onFailure(e -> {
				log.error("Failed to process message {} from {} to {}",
						received.getId(), received.getFrom(), received.getRecipient(), e);
			});
		} catch (Exception e) {
			log.error("Failed to process message on topic {}, packetId {}", topicName, mm.messageId(), e);
		}
	}

	private Future<Void> processInboxMessage(BytesMessage message) {
		final Message.Type type = message.getType();
		if (type == Message.Type.CONTENT_MESSAGE) {
			MessageContent content = MessageContent.parse(message.getPayload());
			PhotonMessage<MessageContent> contentMessage = message.dup(content);
			return context.onContext(repository.putMessage(contentMessage)).andThen(rar -> {
				if (rar.failed())
					log.error("Failed to save the message {} to repository", contentMessage.getId(), rar.cause());

				final Id conversationId = contentMessage.getConversationIdOrThrow();
				getOrCreateConversation(conversationId).andThen(ar -> {
					if (ar.succeeded()) {
						PhotonConversation conv = ar.result();
						conv.update(contentMessage);
					} else {
						log.error("Failed to get conversation {}", conversationId, ar.cause());
					}

					listeners.onMessage(contentMessage);
				});
			});
		}

		if (type == Message.Type.STATE_MESSAGE) {
			Notification notif = Notification.parse(message.getPayload());
			if (notif.getSource().equals(userIdentity.getId()) && notif.isOriginated(getDeviceId())) {
				// This notification was triggered by an RPC request from this device.
				// Since the local state was already updated via the RPC response,
				// this redundant notification can be safely ignored.
				log.trace("Ignoring redundant(originated from self) notification {}", notif);
				return Future.succeededFuture();
			}

			final Id from = message.getFromOrThrow();
			// Notification from home peer?
			if (from.equals(homePeerId))
				return processHomePeerNotification(notif);

			return channel(from).compose(channel -> {
				if (channel == null && notif.getEvent() == Notification.Event.CHANNEL_JOIN) {
					// Create the new channel object for the new joined channel
					// channel join notification is a special case: no channel contact existing
					ChannelInfo ci = notif.getBody();
					if (ci.sessionKey() == null) {
						log.error("Received a channel join notification without sessionKey from {}, ignored", from);
						return Future.succeededFuture();
					}

					// The session key is encrypted with the user's own key; no external decryption needed.
					PhotonChannel ch = new PhotonChannel(ci.channelId(), ci.sessionKey(), ci.ownerId(),
							ci.permission(), ci.name(), ci.notice(), ci.announce(), ci.createdAt(), ci.updateAt());
					return Future.succeededFuture(ch);
				}

				if (notif.getEvent() == Notification.Event.CHANNEL_LEAVE) {
					// Try to acquire the relic channel object if exists

					// A store removal can finish before its sync continuation installs the relic. Finish the
					// already queued contact syncs before deciding whether this notification needs live state.
					return context.onContext(contactSyncChain).map(v -> {
						RelicChannel relic = relicChannelCache.synchronous().getIfPresent(from);
						if (relic != null && relic.notificationId == null) {
							relic.notificationId = notif.getId();
							return relic.channel;
						} else if (relic != null && Objects.equals(relic.notificationId, notif.getId())) {
							return null;
						} else {
							return channel;
						}
					});
				}

				return Future.succeededFuture(channel);
			}).compose(channel -> {
				if (channel == null) {
					log.warn("Received a notification from unknown channel {}, ignored - {}", from, notif);
					return Future.succeededFuture();
				} else {
					return processChannelNotification(channel, notif);
				}
			});
		}

		if (type == Message.Type.HANDSHAKE_MESSAGE) {
			Handshake hs = Handshake.parse(message.getPayload());
			hs.setFrom(message.getFromOrThrow());
			return processHandshake(message.getId(), hs);
		}

		log.warn("Received a CONTROL message from USER inbox, ignored");
		return Future.succeededFuture();
	}

	private Future<Void> processingOutboxMessage(BytesMessage message) {
		message.setSentAt();
		return switch (message.getType()) {
			case CONTENT_MESSAGE -> {
				MessageContent content = MessageContent.parse(message.getPayload());
				PhotonMessage<MessageContent> msg = message.dup(content);
				if (msg.isOriginated(getDeviceId())) {
					log.trace("Message {} sent to {}", msg.getId(), msg.getRecipient());
					// message is sent by this device
					listeners.onSent(msg);
					yield applyCachedDeliveryReceipt(msg.getId());
				} else {
					log.trace("Message {} sent to {} from the other device", msg.getId(), msg.getRecipient());
					// Store futures may complete elsewhere; cache access stays on the client context.
					yield context.onContext(repository.putMessage(msg))
							.andThen(ar -> listeners.onSent(msg))
							.compose(v -> applyCachedDeliveryReceipt(msg.getId()));
				}
			}

			case HANDSHAKE_MESSAGE -> {
				if (message.isOriginated(getDeviceId())) {
					log.trace("Ignoring redundant(originated from self) handshake {} to {}", message.getId(), message.getRecipient());
					yield Future.succeededFuture(); // initialized by this device, ignore
				}

				Handshake handshake = Handshake.parse(message.getPayload());
				yield switch (handshake.getType()) {
					case FRIEND_REQUEST -> {
						String hello = handshake.getBody();
						log.trace("Friend request sent to {}", message.getRecipient());
						// Replaces whatever record this device keeps for the user unless the store already
						// holds this envelope or a newer outgoing request; the week to expiry counts from
						// the moment it was sent.
						PhotonFriendRequest fr = PhotonFriendRequest.received(message.getRecipient(), getUserId(), hello,
								handshake.getTimestamp(), System.currentTimeMillis(), message.getId());
						yield context.onContext(repository.putFriendRequest(fr))
								.compose(v -> applyCachedFriendRequestDeliveryReceipt(message.getId(), message.getRecipient()));
					}

					case FRIEND_REQUEST_ACCEPT -> {
						log.trace("Accept friend request accepted from {}", message.getRecipient());
						yield context.onContext(repository.getFriendRequest(message.getRecipient())).compose(fr -> {
							// Trying to update the existing friend request status.
							// **DO NOT** add the contact here; the accepting device is responsible for adding
							// the new contact and broadcasting the change via a CONTACT_MUTATE notification.
							if (fr == null || fr.isOutgoing() || fr.isAccepted()) {
								log.warn("No pending friend request from {}, ignored", message.getRecipient());
								return Future.succeededFuture();
							}

							Id expectedMessageId = Objects.requireNonNull(((PhotonFriendRequest) fr).getIncomingMessageId());
							long acceptedAt = PhotonFriendRequest.notInTheFuture(handshake.getTimestamp(), System.currentTimeMillis());
							return context.onContext(repository.updateFriendRequestAccepted(
									message.getRecipient(), expectedMessageId, getUserId(), acceptedAt, acceptedAt, message.getId()))
									.compose(updated -> updated ?
											applyCachedFriendRequestDeliveryReceipt(message.getId(), message.getRecipient()) :
											context.succeededFuture());
						});
					}
				};
			}

			case CONTROL_MESSAGE -> {
				log.warn("Received a CONTROL message from USER outbox, ignored");
				yield Future.succeededFuture();
			}

			case STATE_MESSAGE -> {
				log.warn("Received a STATE message from USER outbox, ignored");
				yield Future.succeededFuture();
			}
		};
	}

	private Future<Void> processDeviceInboxMessage(BytesMessage message) {
		if (message.getType() == Message.Type.CONTROL_MESSAGE) {
			return processControlMessage(message);
		} else {
			log.warn("Received a {} from DEVICE inbox, ignored", message.getType());
			return Future.succeededFuture();
		}
	}

	private Future<Void> processControlMessage(BytesMessage message) {
		final RpcResponse response;
		try {
			response = RpcResponse.parse(message.getPayload());
		} catch (Exception e) {
			log.error("Failed to parse RPC response from the message from device inbox", e);
			return Future.failedFuture(e);
		}

		log.trace("Received RPC response {}", response);

		final RpcCall<?> call = inflightRpcCalls.remove(response.getId());
		if (call == null) {
			log.warn("Received a RPC response but no matching call found, ignored");
			return Future.succeededFuture();
		}

		if (response.failed())
			log.warn("RPC call returned an error: {}", response.getError());
		else
			log.debug("RPC call completed successfully");

		call.setResponse(response);
		return Future.succeededFuture();
	}

	private Future<Void> processHandshake(Id messageId, Handshake handshake) {
		final Id from = handshake.getFromOrThrow();

		return switch (handshake.getType()) {
			case FRIEND_REQUEST -> {
				String hello = handshake.getBody();
				log.trace("Received a friend request from {}: {}", from, hello);
				yield contact(from).compose(contact -> {
					if (contact != null) {
						if (contact.isBlocked()) {
							log.debug("Received a friend request from blocked user {}, ignored", from);
							return Future.succeededFuture();
						}

						if (contact.getType() == Contact.Type.FRIEND) {
							log.warn("Received a friend request from a friend {}, ignored", contact.getId());
							return Future.succeededFuture();
						}

						if (contact.getType() == Contact.Type.CHANNEL) {
							log.error("INTERNAL ERROR!!! Received a friend request from a channel {}, ignored", contact.getId());
							return Future.succeededFuture();
						}
					}

					// Replaces whatever record is kept for the sender, whatever its direction or state.
					// The week to expiry counts from the moment it was sent, as on the sender's side, so
					// both sides expire the request together however late it arrives - but never from a
					// time in the future, which would stretch it out.
					PhotonFriendRequest fr = PhotonFriendRequest.received(from, from, hello,
							handshake.getTimestamp(), System.currentTimeMillis(), messageId);
					return context.onContext(repository.putFriendRequest(fr)).andThen(ar -> {
						listeners.onFriendRequest(from, hello);
					});
				});
			}

			case FRIEND_REQUEST_ACCEPT -> {
				log.trace("Received a friend request accept from {}", from);
				yield context.onContext(repository.getFriendRequest(from)).compose(fr -> {
					if (fr == null || !fr.isOutgoing()) {
						log.warn("Received a friend request accept without matched request from: {}, ignored", from);
						return Future.succeededFuture();
					}

					// Accepted and expired are final: a repeated acceptance changes nothing, and neither
					// does one made after the request had expired.
					PhotonFriendRequest request = (PhotonFriendRequest) fr;
					if (request.isAccepted()) {
						log.trace("Friend request to {} is already accepted, ignored", from);
						return Future.succeededFuture();
					}

					// The acceptance time is the other side's clock too; one in the future counts as now.
					long acceptedAt = PhotonFriendRequest.notInTheFuture(handshake.getTimestamp(), System.currentTimeMillis());
					if (request.isExpiredAt(acceptedAt)) {
						log.warn("Received a friend request accept from {} after the request expired, ignored", from);
						return Future.succeededFuture();
					}

					byte[] sessionKey = handshake.getBody();
					if (sessionKey.length != Signature.PrivateKey.BYTES) {
						log.warn("Received a friend request accept with invalid session key from: {}, ignored", from);
						return Future.succeededFuture();
					}

					return contact(from).compose(contact -> {
						if (contact != null && contact.getType() == Contact.Type.CHANNEL) {
							log.error("INTERNAL ERROR!!! Received a friend request accept from a channel {}, ignored", contact.getId());
							return Future.succeededFuture();
						}

						if (contact != null && contact.isBlocked()) {
							log.debug("Received a friend request accept from blocked user {}, ignored", from);
							return Future.succeededFuture();
						}

						Id expectedMessageId = Objects.requireNonNull(request.getOutgoingMessageId());
						request.accept(from, acceptedAt);
						log.trace("Updating friend request status to accepted: {}", from);

						if (contact != null && contact.getType() == Contact.Type.FRIEND) {
							// Another device of this user got here first and the new friend has already
							// been synced to this one; only the request record is left to update.
							log.trace("{} is already a friend, only updating the friend request", from);
							return context.onContext(repository.updateFriendRequestAccepted(
									from, expectedMessageId, from, request.getAcceptedAt(), request.getUpdatedAt())).mapEmpty();
						}

						return context.onContext(repository.updateFriendRequestAccepted(
								from, expectedMessageId, from, request.getAcceptedAt(), request.getUpdatedAt())).andThen(rar -> {
							if (rar.failed())
								log.error("Failed to update the friend request status", rar.cause());
							else if (!Boolean.TRUE.equals(rar.result())) {
								log.warn("Friend request to {} changed before acceptance was applied, ignored", from);
								return;
							}

							byte[] sk = selfContext.encrypt(sessionKey);
							Friend friend = new Friend(from, sk, null);
							log.trace("Saving friend {} locally first...", from);
							context.onContext(repository.putContactLocally(friend)).andThen(ar -> {
								// All user devices receive the 'accept' notification.
								// Since we are lacking a leader-election mechanism between devices, all devices attempt
								// to add the new contact upon receiving the 'accept' notification.
								// The contact synchronization service handles concurrency by ensuring only
								// the first received update is applied and synchronized to all devices.
								log.trace("trying to add the contact {} ...", from);
								addFriendInternal(from, sk, null).andThen(rr -> {
									if (rr.succeeded())
										log.trace("Synced new friend {} cross devices", friend.getId());
									else
										log.trace("Failed to sync new friend {} cross devices", friend.getId(), rr.cause());

									listeners.onFriendRequestAccepted(friend.getId());
								}).otherwiseEmpty();
							});
						}).mapEmpty();
					});
				});
			}
		};
	}

	Future<Void> processDeliveryReceipt(MessageDeliveryReceipt receipt) {
		Id messageId = receipt.getMessageId();
		// Register before the lookup: an outbox write can finish while that lookup is pending.
		earlyReceipts.synchronous().asMap().compute(messageId, (id, previous) -> receipt);
		return context.onContext(repository.messageExists(messageId)).compose(exists -> {
			if (exists)
				return applyCachedDeliveryReceipt(messageId);

			return context.onContext(repository.getFriendRequestUserIdByMessageId(messageId))
					.compose(userId -> userId != null
							? applyCachedFriendRequestDeliveryReceipt(messageId, userId)
							: context.succeededFuture());
		});
	}

	Future<Void> applyCachedDeliveryReceipt(Id messageId) {
		MessageDeliveryReceipt receipt = earlyReceipts.synchronous().getIfPresent(messageId);
		if (receipt == null)
			return context.succeededFuture();

		// Both paths run on the client context; take the entry before starting the asynchronous update.
		earlyReceipts.synchronous().invalidate(messageId);
		return context.onContext(repository.updateMessageDeliveryStatus(messageId, receipt.getStatus(), receipt.getReason(), receipt.getTimestamp()))
				.andThen(ar -> {
					if (ar.succeeded() && ar.result() != null) {
						PhotonConversation conversation = conversationCache.synchronous().getIfPresent(ar.result());
						if (conversation != null)
							conversation.updateDeliveryStatus(receipt);
					}
					listeners.onDeliveryReceipt(receipt);
				}).mapEmpty();
	}

	Future<Void> applyCachedFriendRequestDeliveryReceipt(Id messageId, Id fallbackUserId) {
		MessageDeliveryReceipt receipt = earlyReceipts.synchronous().getIfPresent(messageId);
		if (receipt == null)
			return context.succeededFuture();

		// Both paths run on the client context; take the entry before starting the asynchronous update.
		earlyReceipts.synchronous().invalidate(messageId);
		return context.onContext(repository.updateFriendRequestDeliveryStatus(messageId, receipt.getStatus(), receipt.getReason(), receipt.getTimestamp()))
				.andThen(ar -> {
					if (ar.succeeded()) {
						Id userId = ar.result();
						if (userId != null)
							listeners.onFriendRequestDeliveryReceipt(userId, receipt);
					} else {
						listeners.onFriendRequestDeliveryReceipt(fallbackUserId, receipt);
					}
				}).mapEmpty();
	}

	private Future<Void> processHomePeerNotification(Notification notif) {
		// notification from home peer
		return switch (notif.getEvent()) {
			case MESSAGE_DELIVERY_RECEIPT -> {
				MessageDeliveryReceipt receipt = notif.getBody();
				yield processDeliveryReceipt(receipt);
			}

			case SESSION_NEW -> {
				SessionInfo si = notif.getBody();
				listeners.onNewSession(si);
				yield Future.succeededFuture();
			}

			case CONTACT_SYNC -> {
				ContactSync contactSync = notif.getBody();
				yield enqueueContactSync(contactSync).andThen(ar -> {
					if (ar.succeeded()) {
						if (!ready) {
							log.info("Contact synchronization completed on startup, revision {}, client is ready", contactsRevision);
							ready = true;
							cancelReadinessWatchdog();
							listeners.onContactSynced();
						}
					}
				});
			}

			case CHANNEL_CREATE -> {
				ChannelInfo ci = notif.getBody();
				if (ci.sessionKey() == null) {
					log.error("Received a channel create notification without sessionKey from {}, ignored", notif.getSource());
					yield Future.succeededFuture();
				}

				log.trace("Channel {} created", ci.channelId());

				// The session key is encrypted with the user's own key; no external decryption needed.
				PhotonChannel channel = new PhotonChannel(ci.channelId(), ci.sessionKey(), ci.ownerId(),
						ci.permission(), ci.name(), ci.notice(), ci.announce(), ci.createdAt(), ci.updateAt());

				// Save the channel to the local database immediately to provide a responsive UI.
				// We bypass the official 'contactsRevision' update here because this is a local-only
				// optimistic insert. The server will later broadcast a CONTACT_MUTATE notification
				// triggered by the device that initiated the original CHANNEL_CREATE request,
				// which will perform the formal, synchronized update of the contact list and revision state.
				yield channel(channel.getId()).compose(existing -> {
					if (existing != null) {
						log.trace("Channel already exists(synced as contact), skip save channel");
						return context.succeededFuture();
					}
					return context.onContext(repository.putContactLocally(channel));
				}).compose(v -> {
					if (!ci.members().isEmpty())
						return context.onContext(repository.putChannelMembers(channel.getId(), ci.members()));
					else
						return context.succeededFuture();
				}).andThen(ar -> {
					if (ar.failed())
						log.error("Failed to save channel {} to repository", ci.channelId(), ar.cause());

					listeners.onChannelCreated(channel);
				});
			}

			default -> {
				log.warn("Received an unknown notification from home peer, ignored - {}", notif);
				yield Future.succeededFuture();
			}
		};
	}

	private static class RelicChannel {
		private final PhotonChannel channel;
		private @Nullable Id notificationId;

		private RelicChannel(PhotonChannel channel) {
			this.channel = channel;
		}
	}

	private void retainRelicChannel(PhotonChannel channel, @Nullable Id notificationId) {
		relicChannelCache.synchronous().asMap().compute(channel.getId(), (id, relic) -> {
			if (relic == null || relic.channel.getRevision() != channel.getRevision()) {
				channel.setRelic(true);
				relic = new RelicChannel(channel);
			}

			if (notificationId != null)
				relic.notificationId = notificationId;
			return relic;
		});
	}

	private Future<Void> processChannelNotification(PhotonChannel channel, Notification notif) {
		return switch (notif.getEvent()) {
			case CHANNEL_DELETE -> {
				log.trace("Channel {} deleted", channel.getId());
				yield context.onContext(repository.removeContactLocally(channel.getId())).compose(removed -> {
					contactCache.synchronous().invalidate(channel.getId());
					return removeContactsInternal(List.of(channel.getId())).andThen(sar -> {
						if (sar.succeeded())
							log.debug("Synced channel {} remove on CHANNEL_DELETE cross devices", channel.getId());
						else
							log.debug("Failed to sync channel {} remove on CHANNEL_DELETE cross devices", channel.getId());

						listeners.onChannelDeleted(channel);
					});
				}).mapEmpty();
			}

			case CHANNEL_JOIN -> {
				log.trace("Channel {} joined", channel.getId());
				yield channel(channel.getId()).compose(existing -> {
					if (existing == null) {
						// Save the channel to the local database immediately to provide a responsive UI.
						// We bypass the official 'contactsRevision' update here because this is a local-only
						// optimistic insert. The server will later broadcast a CONTACT_MUTATE notification
						// triggered by the device that initiated the original CHANNEL_CREATE request,
						// which will perform the formal, synchronized update of the contact list and revision state.
						return context.onContext(repository.putContactLocally(channel));
					} else {
						// ready synced the channel contact
						return context.succeededFuture();
					}
				}).compose(v -> {
					// put the channel members to the local database
					ChannelInfo ci = notif.getBody();
					if (!ci.members().isEmpty())
						return context.onContext(repository.putChannelMembers(channel.getId(), ci.members()));
					else
						return context.succeededFuture();
				}).andThen(ar -> {
					listeners.onJoinedChannel(channel);
				});
			}

			case CHANNEL_LEAVE -> {
				log.trace("Channel {} left", channel.getId());
				if (channel.isRelic()) {
					listeners.onLeftChannel(channel);
					yield context.succeededFuture();
				}

				yield context.onContext(repository.removeContactLocally(channel.getId())).andThen(ar -> {
					retainRelicChannel(channel, notif.getId());
					contactCache.synchronous().invalidate(channel.getId());

					listeners.onLeftChannel(channel);
				}).mapEmpty();
			}

			case CHANNEL_OWNERSHIP_TRANSFER -> {
				Id newOwnerId = notif.getBody();
				log.trace("Channel {} ownership transfer to {}", channel.getId(), newOwnerId);

				yield channel.tryLoadMembers().compose(v -> {
					Id oldOwnerId = channel.getOwnerId();
					Optional<Channel.Member> oldOwner = channel.getMember(channel.getOwnerId());
					Optional<Channel.Member> newOwner = channel.getMember(newOwnerId);
					Future<Void> future;
					if (oldOwner.isEmpty() || newOwner.isEmpty()) {
						// not up-to-date?
						log.warn("Looks like channel {} is outdated, try to refresh", channel.getId());
						future = refreshChannel(channel);
					} else {
						future = context.onContext(repository.updateChannelOwnership(channel.getId(), channel.getOwnerId(), newOwnerId)).compose(vv -> {
							PhotonChannel updatedChannel = channel.editChannel().setOwnerId(newOwnerId).build();
							repository.putContactLocally(updatedChannel);
							updatedChannel.invalidateMembers();
							contactCache.synchronous().invalidate(channel.getId());
							return context.succeededFuture();
						}, error -> {
							log.warn("Update channel ownership failed, looks like channel {} is outdated, try to refresh", channel.getId());
							return refreshChannel(channel);
						});
					}
					return future.andThen(ar -> {
						listeners.onChannelOwnershipTransferred(channel, oldOwnerId, newOwnerId);
					});
				});
			}

			case CHANNEL_SESSION_KEY_ROTATE -> {
				log.trace("Channel {} session key rotated", channel.getId());
				byte[] sessionKey = notif.getBody();
				PhotonContact updatedChannel = channel.edit().setSessionKey(sessionKey).build();
				yield context.onContext(repository.putContactLocally(updatedChannel)).andThen(ar -> {
					contactCache.synchronous().invalidate(channel.getId());
					listeners.onChannelSessionKeyRotated(channel);
				});
			}

			case CHANNEL_INFO_UPDATE -> {
				log.trace("Channel {} info updated: {}", channel.getId(), notif.getBody());
				PhotonChannel updatedChannel = channel.editChannel().patch(notif.getBody()).build();
				yield context.onContext(repository.putContactLocally(updatedChannel)).andThen(ar -> {
					contactCache.synchronous().invalidate(channel.getId());
					listeners.onChannelUpdated(updatedChannel);
				});
			}

			case CHANNEL_MEMBERS_ROLE_UPDATE -> {
				ChannelMembersRole content = notif.getBody();
				log.trace("Channel {} members role updated: {} - {}", channel.getId(), content.role(), content.memberIds());
				yield context.onContext(repository.updateChannelMembersRole(channel.getId(), content.memberIds(), content.role())).andThen(ar -> {
					channel.invalidateMembers();
					context.onContext(repository.getChannelMembers(channel.getId(), content.memberIds())).onSuccess(members -> {
						listeners.onChannelMembersRoleChanged(channel, members, content.role());
					});
				}).mapEmpty();
			}

			case CHANNEL_MEMBERS_BAN -> {
				List<Id> memberIds = notif.getBody();
				log.trace("Channel {} members banned: {}", channel.getId(), memberIds);
				yield context.onContext(repository.updateChannelMembersRole(channel.getId(), memberIds, Channel.Role.BANNED)).andThen(ar -> {
					channel.invalidateMembers();
					context.onContext(repository.getChannelMembers(channel.getId(), memberIds)).onSuccess(members -> {
						listeners.onChannelMembersBanned(channel, members);
					});
				}).mapEmpty();
			}

			case CHANNEL_MEMBERS_UNBAN -> {
				List<Id> memberIds = notif.getBody();
				log.trace("Channel {} members unbanned: {}", channel.getId(), memberIds);
				yield context.onContext(repository.updateChannelMembersRole(channel.getId(), memberIds, Channel.Role.MEMBER)).andThen(ar -> {
					channel.invalidateMembers();
					context.onContext(repository.getChannelMembers(channel.getId(), memberIds)).onSuccess(members -> {
						listeners.onChannelMembersUnbanned(channel, members);
					});
				}).mapEmpty();
			}

			case CHANNEL_MEMBERS_REMOVE -> {
				List<Id> memberIds = notif.getBody();
				log.trace("Channel {} members removed: {}", channel.getId(), memberIds);
				yield context.onContext(repository.getChannelMembers(channel.getId(), memberIds)).compose(known -> {
					// The local member rows can be behind this notification: the member join it refers
					// to may not be applied yet, or may never have arrived. Fall back to the ids the
					// notification carries, so the removal is always applied and reported - dropping it
					// would leave the removed member, or this user's own channel contact, behind
					// forever. Mirrors the CHANNEL_MEMBER_LEAVE handling below.
					List<Channel.Member> members = resolveNotifiedMembers(known, memberIds);

					if (memberIds.contains(getUserId())) {
						return context.onContext(repository.removeContactLocally(channel.getId())).compose(removed -> {
							contactCache.synchronous().invalidate(channel.getId());
							// All user devices receive the 'CHANNEL_MEMBERS_REMOVE' notification.
							// Since we are lacking a leader-election mechanism between devices, all devices attempt
							// to remove the channel contact upon receiving the notification.
							// The contact synchronization service handles concurrency by ensuring only
							// the first received update is applied and synchronized to all devices.
							return removeContactsInternal(List.of(channel.getId())).andThen(sar -> {
								if (sar.succeeded())
									log.debug("Synced channel {} remove cross devices", channel.getId());
								else
									log.debug("Failed to sync channel {} remove cross devices", channel.getId());

								listeners.onChannelMembersRemoved(channel, members);
							}).otherwiseEmpty();
						});
					} else {
						return context.onContext(repository.removeChannelMembers(channel.getId(), memberIds)).andThen(ar -> {
							channel.invalidateMembers();
							listeners.onChannelMembersRemoved(channel, members);
						}).mapEmpty();
					}
				});
			}

			case CHANNEL_MEMBER_JOIN -> {
				ChannelMember member = notif.getBody();
				log.trace("Channel {} member joined: {}", channel.getId(), member);
				yield context.onContext(repository.putChannelMember(channel.getId(), member)).andThen(ar -> {
					channel.invalidateMembers();
					listeners.onChannelMemberJoined(channel, member);
				});
			}

			case CHANNEL_MEMBER_LEAVE -> {
				Id memberId = notif.getBody();
				log.trace("Channel {} member left: {}", channel.getId(), memberId);
				yield context.onContext(repository.getChannelMember(channel.getId(), memberId)).compose(member -> {
							if (member == null)
								return context.succeededFuture(new ChannelMember(memberId, Channel.Role.MEMBER, 0));
							else
								return context.onContext(repository.removeChannelMember(channel.getId(), memberId)).map(member);
						}, error ->
								context.succeededFuture(new ChannelMember(memberId, Channel.Role.MEMBER, 0))
				).onSuccess(member -> {
					channel.invalidateMembers();
					listeners.onChannelMemberLeft(channel, member);
				}).mapEmpty();
			}

			default -> {
				log.warn("Received an unknown notification from channel {}, ignored", channel.getId());
				yield Future.succeededFuture();
			}
		};
	}

	// Pairs every member id carried by a channel membership notification with the member record this
	// client holds for it, synthesizing a placeholder for the ids it does not know about. Keeps a
	// notification from being dropped only because the local member rows have not caught up yet.
	static List<Channel.Member> resolveNotifiedMembers(List<Channel.Member> known, List<Id> memberIds) {
		if (known.size() == memberIds.size())
			return known;

		Map<Id, Channel.Member> knownById = new HashMap<>(known.size());
		for (Channel.Member member : known)
			knownById.put(member.getId(), member);

		List<Channel.Member> members = new ArrayList<>(memberIds.size());
		for (Id memberId : memberIds)
			members.add(knownById.getOrDefault(memberId, new ChannelMember(memberId, Channel.Role.MEMBER, 0)));

		return members;
	}

	enum MutationOrder {
		/** Made against the local revision: the next change to apply. */
		APPLY,
		/** Made against an older revision: already applied, a redelivery or a replay. */
		ALREADY_APPLIED,
		/** Made against a newer revision: the changes in between were missed. */
		GAP
	}

	static MutationOrder mutationOrder(int baseRevision, int localRevision) {
		if (baseRevision == localRevision)
			return MutationOrder.APPLY;

		return baseRevision < localRevision ? MutationOrder.ALREADY_APPLIED : MutationOrder.GAP;
	}

	// The revision only moves forward: the response to a local mutation can be handled after a
	// contact sync that already applied a later change.
	private void advanceContactsRevision(int revision) {
		if (revision > contactsRevision)
			contactsRevision = revision;
	}

	/**
	 * Applies a contact sync after every contact sync queued before it. The deltas are checked against
	 * the local revision, which only holds while they are applied one at a time. A reconnect starts a
	 * new queue: syncs still queued from the previous connection are dropped, the new connection's
	 * startup sync covers them.
	 */
	private Future<Void> enqueueContactResync() {
		final int generation = contactSyncGeneration;
		Future<Void> synced = contactSyncChain.transform(ar -> {
			if (generation != contactSyncGeneration)
				return Future.failedFuture(new IllegalStateException("Contact sync superseded by a reconnect"));

			return resyncContacts();
		});
		contactSyncChain = synced.otherwiseEmpty();
		return synced;
	}

	private Future<Void> enqueueContactSync(ContactSync contactSync) {
		final int generation = contactSyncGeneration;
		Future<Void> applied = contactSyncChain.transform(ar -> {
			if (generation != contactSyncGeneration)
				return Future.failedFuture(new IllegalStateException("Contact sync superseded by a reconnect"));

			return applyContactSync(contactSync, true);
		});
		contactSyncChain = applied.otherwiseEmpty();
		return applied;
	}

	/**
	 * Applies a contact sync from the service.
	 * <p>
	 * Each delta mutation is based on the revision it was made against: one based on the local
	 * revision is applied, one based on an older revision was already applied (a redelivery, or a
	 * change stored for this device while the connect-time sync already included it) and is skipped,
	 * and one based on a newer revision means changes were missed, so the missing changes are fetched
	 * from the service instead of applying this one over the gap.
	 *
	 * @param contactSync the contact sync to apply
	 * @param resyncOnGap whether a gap is repaired by fetching the missing changes; false for the
	 *                    service's answer to that fetch, which must not have a gap itself
	 */
	private Future<Void> applyContactSync(ContactSync contactSync, boolean resyncOnGap) {
		log.info("Applying contact sync: local revision {}, remote revision {} ...",
				contactsRevision, contactSync.getRevision());

		return switch (contactSync.getType()) {
			case UP_TO_DATE -> {
				log.debug("Local contacts are up-to-date");
				yield Future.succeededFuture();
			}

			case DELTA -> {
				List<ContactMutation> mutations = contactSync.getMutations();
				int base = mutations.isEmpty() ? contactSync.getRevision() : mutations.get(0).getRevision();
				if (mutationOrder(base, contactsRevision) == MutationOrder.GAP) {
					if (!resyncOnGap) {
						log.error("Contact sync from revision {} does not continue the local revision {}",
								base, contactsRevision);
						yield Future.failedFuture(new IllegalStateException("Contact sync does not continue the local revision"));
					}

					log.warn("Missed contact changes between revision {} and {}, fetching them", contactsRevision, base);
					yield resyncContacts();
				}

				log.debug("Applying contact updates with delta");
				Future<Void> applyChain = Future.succeededFuture();
				for (ContactMutation mutation : mutations) {
					applyChain = applyChain.compose(v -> switch (mutationOrder(mutation.getRevision(), contactsRevision)) {
						case APPLY -> applyContactMutation(mutation);
						case ALREADY_APPLIED -> {
							log.debug("Contact mutation(base rev {}) already applied, local revision {}, skipped",
									mutation.getRevision(), contactsRevision);
							yield Future.succeededFuture();
						}
						case GAP -> Future.failedFuture(new IllegalStateException("Contact mutation based on revision " +
								mutation.getRevision() + " does not continue the local revision " + contactsRevision));
					});
				}
				yield applyChain.compose(v -> {
					if (contactsRevision < contactSync.getRevision()) {
						log.error("the revision not up-to-data after applied the mutations, expected: {}, actual: {}",
								contactSync.getRevision(), contactsRevision);
						return Future.failedFuture(new IllegalStateException("the revision not up-to-data after applied the mutations"));
					}

					return Future.succeededFuture();
				});
			}

			case SNAPSHOT -> {
				int revision = contactSync.getRevision();
				List<Contact> contacts;
				try {
					contacts = snapshotContacts(contactSync);
				} catch (IllegalArgumentException e) {
					// PhotonContact.fromOpaque will throw exception
					log.error("Failed to parse opaque contact from snapshot", e);
					yield Future.failedFuture(e);
				}

				// The service answers UP_TO_DATE when the revisions are equal, so a snapshot is either
				// ahead of this device or behind it.
				if (revision > contactsRevision) {
					log.debug("Applying contact updates with snapshot");
					yield applySnapshot(revision, contacts);
				}

				log.warn("The service is behind this device (local revision {}, service revision {}), reconciling contacts",
						contactsRevision, revision);
				yield reconcileContacts(revision, contacts, RECONCILE_ATTEMPTS);
			}
		};
	}

	private List<Contact> snapshotContacts(ContactSync contactSync) {
		return contactSync.getContacts().stream()
				.map(opaque -> (Contact) PhotonContact.fromOpaque(opaque, selfContext))
				.collect(Collectors.toUnmodifiableList());
	}

	/**
	 * Applies a snapshot from a service that is ahead of this device: the snapshot is the whole truth,
	 * so the local contacts it does not have are removed. They are removed at the OLD revision and the
	 * snapshot is stored after: if storing it fails, the stored revision is still the old one and the
	 * next sync sends the snapshot again.
	 */
	private Future<Void> applySnapshot(int revision, List<Contact> snapshot) {
		final int localRevision = contactsRevision;
		return context.onContext(repository.getAllContacts()).compose(device -> {
			SnapshotChanges changes = snapshotChanges(device, snapshot);
			Future<?> removal = changes.removed().isEmpty() ? context.succeededFuture() :
					removeSyncedContacts(localRevision, changes.removed());

			return removal.compose(v -> context.onContext(repository.putContacts(revision, snapshot))).onSuccess(v -> {
				contactsRevision = revision;
				contactCache.synchronous().invalidateAll();

				if (!changes.removed().isEmpty())
					listeners.onContactsRemoved(changes.removed());
				notifyContactsAdded(changes.added());
				if (!changes.updated().isEmpty())
					listeners.onContactsUpdated(changes.updated());
			});
		});
	}

	/**
	 * Reconciles this device with a service that is behind it: the service lost contact state this
	 * device has (its database was restored or reset, or the user moved to it). Nothing is removed:
	 * this device cannot tell "removed on the service" from "lost by the service", and it owns its
	 * data. Per contact, the copy with the later update wins; the ones this device wins are uploaded.
	 * <p>
	 * The stored revision is written only when every upload is done: until then it stays at this
	 * device's old, higher revision, so a reconcile cut short by a disconnect finds the device still
	 * ahead at the next connect, and finishes then.
	 */
	private Future<Void> reconcileContacts(int revision, List<Contact> snapshot, int attempts) {
		// An upload in flight at a disconnect can still complete after the reconnect (its response is
		// kept for this device), and must not carry on beside the new connection's reconcile.
		final int generation = contactSyncGeneration;
		return context.onContext(repository.getAllContacts()).compose(device -> {
			Reconciliation plan = reconciliation(device, snapshot);
			log.info("Reconciling contacts: {} from the service, {} to add to it, {} to update on it",
					plan.fromService().size(), plan.uploadAdds().size(), plan.uploadUpdates().size());

			Future<Void> stored = context.succeededFuture();
			for (Contact contact : plan.fromService())
				stored = stored.compose(v -> context.onContext(repository.putContactLocally(contact)));

			return stored.compose(v -> {
				// Mutations must be based on the service's revision from here on.
				contactsRevision = revision;
				contactCache.synchronous().invalidateAll();
				notifyContactsAdded(plan.added());
				if (!plan.updated().isEmpty())
					listeners.onContactsUpdated(plan.updated());

				Future<Void> uploads = context.succeededFuture();
				for (Contact contact : plan.uploadAdds())
					uploads = uploads.compose(vv -> uploadContact((PhotonContact) contact, true, generation));
				for (Contact contact : plan.uploadUpdates())
					uploads = uploads.compose(vv -> uploadContact((PhotonContact) contact, false, generation));

				return uploads;
			}).compose(v -> context.onContext(repository.putContacts(contactsRevision, List.of())));
		}).recover(e -> {
			// Another device of the user changed the contacts meanwhile - most likely it is
			// reconciling too. Start over from a fresh snapshot, which has its uploads.
			if (attempts > 1 && generation == contactSyncGeneration &&
					(e instanceof RevisionOutdateException || e instanceof ContactAlreadyExistsException)) {
				log.info("Contacts changed on the service during the reconcile, starting over: {}", e.getMessage());
				return sendRpcCall(homePeerId, RpcCall.contactSync(SNAPSHOT_REQUEST_REVISION)).compose(sync -> {
					if (sync.getType() != ContactSync.Type.SNAPSHOT)
						return Future.failedFuture(new IllegalStateException("Expected a contact snapshot, got " + sync.getType()));

					return reconcileContacts(sync.getRevision(), snapshotContacts(sync), attempts - 1);
				});
			}

			if (generation != contactSyncGeneration)
				log.debug("Contact reconcile from a previous connection ended: {}", e.getMessage());
			else if (e instanceof NotConnectedException)
				// The stored revision is still ahead of the service: the next connect finishes it.
				log.warn("Contact reconcile cut short by a disconnect, it resumes at the next connect");
			else
				log.error("Failed to reconcile contacts with the service", e);
			return Future.failedFuture(e);
		});
	}

	private Future<Void> uploadContact(PhotonContact contact, boolean add, int generation) {
		if (generation != contactSyncGeneration)
			return Future.failedFuture(new IllegalStateException("Contact reconcile superseded by a reconnect"));

		OpaqueContact opaque = contact.toOpaque(selfContext);
		ContactMutation mutation = add ? ContactMutation.add(contactsRevision, opaque) :
				ContactMutation.update(contactsRevision, opaque);
		return sendRpcCall(homePeerId, RpcCall.contactMutate(mutation)).compose(revision -> {
			contactsRevision = revision;
			// The contact only: the stored revision is written when the whole reconcile is done.
			return context.onContext(repository.putContactLocally(contact.edit().setRevision(revision).build()));
		});
	}

	private void notifyContactsAdded(List<Contact> added) {
		for (Contact contact : added) {
			if (contact instanceof PhotonChannel ch)
				refreshChannel(ch).andThen(v -> listeners.onContactAdded(contact));
			else
				listeners.onContactAdded(contact);
		}
	}

	record SnapshotChanges(List<Id> removed, List<Contact> added, List<Contact> updated) {}

	/**
	 * What a snapshot from a service ahead of this device changes: the device's contacts it does not
	 * have are removed, and its contacts are added or, when they differ, updated.
	 */
	static SnapshotChanges snapshotChanges(Collection<Contact> device, Collection<Contact> snapshot) {
		Map<Id, Contact> onDevice = new HashMap<>();
		for (Contact contact : device)
			onDevice.put(contact.getId(), contact);

		List<Contact> added = new ArrayList<>();
		List<Contact> updated = new ArrayList<>();
		for (Contact contact : snapshot) {
			Contact local = onDevice.remove(contact.getId());
			if (local == null)
				added.add(contact);
			else if (local.getUpdatedAt() != contact.getUpdatedAt())
				updated.add(contact);
		}

		return new SnapshotChanges(List.copyOf(onDevice.keySet()), added, updated);
	}

	/**
	 * @param fromService   the service's copies to store on this device: the ones it lacks, and the
	 *                      ones the service updated at least as late (a tie keeps the service's)
	 * @param added         of those, the new ones on this device
	 * @param updated       of those, the ones replacing an older copy on this device
	 * @param uploadAdds    this device's contacts the service does not have
	 * @param uploadUpdates this device's copies updated later than the service's
	 */
	record Reconciliation(List<Contact> fromService, List<Contact> added, List<Contact> updated,
						  List<Contact> uploadAdds, List<Contact> uploadUpdates) {}

	/**
	 * How the contacts of a service that is behind this device merge with this device's: per contact
	 * the copy with the later update wins, and nothing is removed.
	 */
	static Reconciliation reconciliation(Collection<Contact> device, Collection<Contact> snapshot) {
		Map<Id, Contact> onDevice = new HashMap<>();
		for (Contact contact : device)
			onDevice.put(contact.getId(), contact);

		List<Contact> fromService = new ArrayList<>();
		List<Contact> added = new ArrayList<>();
		List<Contact> updated = new ArrayList<>();
		List<Contact> uploadUpdates = new ArrayList<>();
		for (Contact contact : snapshot) {
			Contact local = onDevice.remove(contact.getId());
			if (local == null) {
				fromService.add(contact);
				added.add(contact);
			} else if (local.getUpdatedAt() > contact.getUpdatedAt()) {
				uploadUpdates.add(local);
			} else {
				fromService.add(contact);
				if (local.getUpdatedAt() != contact.getUpdatedAt())
					updated.add(contact);
			}
		}

		return new Reconciliation(fromService, added, updated, List.copyOf(onDevice.values()), uploadUpdates);
	}

	// A reconcile that another device interrupts starts over, at most this many times in all.
	private static final int RECONCILE_ATTEMPTS = 3;
	// A revision no service reaches: asking for the changes since it always gets a snapshot.
	private static final int SNAPSHOT_REQUEST_REVISION = Integer.MAX_VALUE;

	private Future<Void> resyncContacts() {
		return sendRpcCall(homePeerId, RpcCall.contactSync(contactsRevision))
				.compose(contactSync -> applyContactSync(contactSync, false));
	}

	private Future<Boolean> removeSyncedContacts(int revision, List<Id> contactIds) {
		// Read before deleting so even an uncached channel can supply its final notification.
		return context.onContext(repository.getContacts(contactIds)).compose(contacts ->
				context.onContext(repository.removeContacts(revision, contactIds)).onSuccess(removed -> {
					for (Contact contact : contacts) {
						if (contact instanceof PhotonChannel channel)
							retainRelicChannel(channel, null);
					}
				}));
	}

	private Future<Void> applyContactMutation(ContactMutation mutation) {
		final int revision = mutation.getRevision() + 1;
		return switch (mutation.getOp()) {
			case ADD -> {
				PhotonContact contact;
				try {
					contact = PhotonContact.fromOpaque(Objects.requireNonNull(mutation.getData()), selfContext);
				} catch (IllegalArgumentException e) {
					log.error("Failed to parse opaque contact from mutation", e);
					yield context.failedFuture(e);
				}

				log.trace("Applying contact mutation(base rev {}): add {}", mutation.getRevision(), contact.getId());
				yield context.onContext(repository.putContacts(revision, List.of(contact))).onSuccess(v -> {
					advanceContactsRevision(revision);
					contactCache.synchronous().invalidate(contact.getId());
					if (contact instanceof PhotonChannel ch)
						refreshChannel(ch).andThen(v2 -> listeners.onContactAdded(contact));
					else
						listeners.onContactAdded(contact);
				});
			}

			case UPDATE -> {
				PhotonContact contact;
				try {
					contact = PhotonContact.fromOpaque(Objects.requireNonNull(mutation.getData()), selfContext);
				} catch (IllegalArgumentException e) {
					log.error("Failed to parse opaque contact from mutation", e);
					yield context.failedFuture(e);
				}

				log.trace("Applying contact mutation(base rev {}): update {}", mutation.getRevision(), contact.getId());
				yield context.onContext(repository.putContacts(revision, List.of(contact))).onSuccess(v -> {
					advanceContactsRevision(revision);
					contactCache.synchronous().invalidate(contact.getId());
					listeners.onContactsUpdated(List.of(contact));
				});
			}

			case REMOVE -> {
				List<Id> contactIds = Objects.requireNonNull(mutation.getData());
				log.trace("Applying contact mutation(base rev {}): remove {}", mutation.getRevision(), contactIds);
				yield removeSyncedContacts(revision, contactIds).<@Nullable Void>map(removed -> {
					advanceContactsRevision(revision);
					contactCache.synchronous().invalidateAll(contactIds);
					if (removed)
						listeners.onContactsRemoved(contactIds);
					return null;
				});
			}

			case CLEAR -> context.onContext(repository.clearContacts(revision)).onSuccess(v -> {
				log.trace("Applying contact mutation(base rev {}): clear", mutation.getRevision());
				advanceContactsRevision(revision);
				contactCache.synchronous().invalidateAll();
				listeners.onContactsCleared();
			});
		};
	}
}
