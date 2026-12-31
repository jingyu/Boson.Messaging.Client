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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;

import io.bosonnetwork.Id;
import io.bosonnetwork.crypto.Signature;
import io.bosonnetwork.photonmessaging.Configuration;
import io.bosonnetwork.photonmessaging.DeliveryStatus;
import io.bosonnetwork.photonmessaging.FriendRequestListener;
import io.bosonnetwork.photonmessaging.Message;
import io.bosonnetwork.photonmessaging.MessageDeliveryReceipt;
import io.bosonnetwork.photonmessaging.MessageListener;
import io.bosonnetwork.photonmessaging.MessagingStore.StoredFriendRequest;
import io.bosonnetwork.photonmessaging.MessagingStore.StoredMessage;
import io.bosonnetwork.photonmessaging.impl.database.SqliteDatabase;
import io.bosonnetwork.vertx.VertxContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ExtendWith(VertxExtension.class)
class EarlyDeliveryReceiptTests {
	@TempDir Path directory;
	private SqliteDatabase store;
	private PhotonMessagingClient client;
	private Context clientContext;
	private Context listenerContext;
	private Context updateContext;
	private final List<MessageDeliveryReceipt> received = new ArrayList<>();
	private final List<Id> friendReceiptUsers = new ArrayList<>();
	private final List<MessageDeliveryReceipt> friendReceipts = new ArrayList<>();
	private final List<Id> friendAcceptedUsers = new ArrayList<>();
	private Id delayedMessage;
	private Promise<Boolean> lookup;
	private Id delayedFriendMessage;
	private Promise<Id> friendLookup;
	private Id delayedContact;
	private Promise<Void> contactGate;
	private boolean failUpdate;
	private boolean failFriendUpdate;
	private boolean failPut;
	private boolean foreignPutCompletion;
	private Promise<Void> putGate;
	private Promise<Void> friendPutGate;
	private Promise<Void> secondFriendPutGate;
	private int friendPuts;
	private final List<String> events = new ArrayList<>();
	private int updates;
	private int friendUpdates;

	private final Promise<Void> receiptNotified = Promise.promise();
	private final Promise<Void> sentNotified = Promise.promise();
	private final Promise<Void> friendReceiptNotified = Promise.promise();

	@BeforeEach
	void setUp(Vertx vertx, VertxTestContext context) {
		store = new SqliteDatabase("jdbc:sqlite:" + directory.resolve("messages.db"), 1) {
			@Override
			public Future<Long> putMessage(StoredMessage message) {
				if (failPut)
					return Future.failedFuture("outbox write failed");
				Future<Long> stored = putGate == null ? super.putMessage(message) : putGate.future().compose(v -> super.putMessage(message));
				if (!foreignPutCompletion)
					return stored;
				Promise<Long> completed = Promise.promise();
				stored.onComplete(ar -> CompletableFuture.runAsync(() -> completed.handle(ar)));
				return completed.future();
			}

			@Override
			public Future<Boolean> existsMessage(Id id) {
				return id.equals(delayedMessage) ? lookup.future() : super.existsMessage(id);
			}

			@Override
			public Future<Id> updateMessageDeliveryStatus(Id id, DeliveryStatus status, String reason, long date) {
				updates++;
				updateContext = Vertx.currentContext();
				return failUpdate ? Future.failedFuture("status write failed") :
						super.updateMessageDeliveryStatus(id, status, reason, date);
			}

			@Override
			public Future<Void> putFriendRequest(StoredFriendRequest request) {
				int call = ++friendPuts;
				Promise<Void> gate = call == 2 && secondFriendPutGate != null ? secondFriendPutGate : friendPutGate;
				Future<Void> stored = gate == null ? super.putFriendRequest(request) :
						gate.future().compose(v -> super.putFriendRequest(request));
				if (!foreignPutCompletion)
					return stored;
				Promise<Void> completed = Promise.promise();
				stored.onComplete(ar -> CompletableFuture.runAsync(() -> completed.handle(ar)));
				return completed.future();
			}

			@Override
			public Future<Id> getFriendRequestUserIdByMessageId(Id id) {
				return id.equals(delayedFriendMessage) ? friendLookup.future() : super.getFriendRequestUserIdByMessageId(id);
			}

			@Override
			public Future<Id> updateFriendRequestDeliveryStatus(Id id, DeliveryStatus status, String reason, long date) {
				friendUpdates++;
				updateContext = Vertx.currentContext();
				return failFriendUpdate ? Future.failedFuture("friend status write failed") :
						super.updateFriendRequestDeliveryStatus(id, status, reason, date);
			}

			@Override
			public Future<io.bosonnetwork.photonmessaging.MessagingStore.StoredContact> getContact(Id contactId) {
				if (contactId.equals(delayedContact) && contactGate != null)
					return contactGate.future().compose(v -> super.getContact(contactId));
				return super.getContact(contactId);
			}
		};
		Configuration config = Configuration.builder().userKey(Signature.KeyPair.random())
				.deviceKey(Signature.KeyPair.random())
				.servicePeerId(Id.of(Signature.KeyPair.random().publicKey().bytes()))
				.serviceEndpoint("mqtt://127.0.0.1:1883").dataDir(directory).store(store).build();
		client = new PhotonMessagingClient(vertx, null, config);
		clientContext = client.vertxContext();
		listenerContext = VertxContext.ofNew(vertx).context();
		listenerContext.runOnContext(v -> {
			client.addMessageListener(new MessageListener() {
				public void onMessage(Message message) {
				}

				public void onSent(Message message) {
					events.add(Vertx.currentContext() == listenerContext ? "sent" : "foreign-sent");
					sentNotified.tryComplete();
				}

				public void onDeliveryReceipt(MessageDeliveryReceipt receipt) {
					received.add(receipt);
					events.add(Vertx.currentContext() == listenerContext ? "receipt" : "foreign-receipt");
					receiptNotified.tryComplete();
				}
			});
			client.addFriendRequestListener(new FriendRequestListener() {
				@Override
				public void onFriendRequest(Id userId, String hello) {
				}

				@Override
				public void onFriendRequestAccepted(Id userId) {
					friendAcceptedUsers.add(userId);
				}

				@Override
				public void onFriendRequestDeliveryReceipt(Id userId, MessageDeliveryReceipt receipt) {
					friendReceiptUsers.add(userId);
					friendReceipts.add(receipt);
					events.add(Vertx.currentContext() == listenerContext ? "friend-receipt" : "foreign-friend-receipt");
					friendReceiptNotified.tryComplete();
				}
			});
			run(() -> store.open(vertx).mapEmpty()).onComplete(context.succeedingThenComplete());
		});
	}

	@AfterEach
	void tearDown(VertxTestContext context) {
		store.close().onComplete(context.succeedingThenComplete());
	}

	private Future<Void> run(Callable<Future<Void>> operation) {
		return VertxContext.call(clientContext, operation);
	}

	private Future<Void> awaitReceipt() {
		return Future.fromCompletionStage(receiptNotified.future().toCompletionStage(), clientContext);
	}

	private Future<Void> awaitSent() {
		return Future.fromCompletionStage(sentNotified.future().toCompletionStage(), clientContext);
	}

	private Future<Void> awaitFriendReceipt() {
		return Future.fromCompletionStage(friendReceiptNotified.future().toCompletionStage(), clientContext);
	}

	private Future<Void> drainListeners() {
		Promise<Void> done = Promise.promise();
		listenerContext.runOnContext(v -> done.complete());
		return Future.fromCompletionStage(done.future().toCompletionStage(), clientContext);
	}

	private StoredMessage row(Id id) {
		return new StoredMessage(0, id, Id.random(), 1, Id.random(), Message.Type.CONTENT_MESSAGE.value(),
				Id.random(), 1L, "text/plain", null, new byte[] {1}, 1L, 0L,
				DeliveryStatus.UNDELIVERED, null, 0L);
	}

	private MessageDeliveryReceipt receipt(Id id) {
		return new MessageDeliveryReceipt(id, DeliveryStatus.RECIPIENT_UNKNOWN, null, 123L);
	}

	private Future<Void> outbox(Id id) {
		BytesMessage message = new BytesMessage(id, Id.random(), Message.Type.CONTENT_MESSAGE, 1L,
				MessageContent.text("outbox content").serialize());
		message.setFrom(client.getUserId());
		message.setConversationId(message.getRecipient());
		try {
			java.lang.reflect.Method method = PhotonMessagingClient.class.getDeclaredMethod("processingOutboxMessage", BytesMessage.class);
			method.setAccessible(true);
			@SuppressWarnings("unchecked") Future<Void> result = (Future<Void>) method.invoke(client, message);
			return result;
		} catch (Exception e) { return Future.failedFuture(e); }
	}

	@Test
	void pendingOutboxWriteAppliesItsCachedReceiptAfterOnSent(VertxTestContext context) {
		Id id = Id.random();
		putGate = Promise.promise();
		foreignPutCompletion = true;
		run(() -> {
			Future<Void> writing = outbox(id);
			return client.processDeliveryReceipt(receipt(id)).compose(v -> {
				context.verify(() -> { assertFalse(writing.isComplete()); assertTrue(events.isEmpty()); });
				putGate.complete();
				return writing;
			}).compose(v -> awaitReceipt()).compose(v -> store.getMessage(id)).map(saved -> {
				context.verify(() -> {
					assertSame(clientContext, updateContext);
					assertEquals(DeliveryStatus.RECIPIENT_UNKNOWN, saved.deliveryStatus());
					assertEquals(List.of("sent", "receipt"), events);
				});
				return (Void) null;
			});
		}).onComplete(context.succeedingThenComplete());
	}

	@Test
	void failedOutboxWriteStillNotifiesSentWithoutCreatingAPhantomMessage(VertxTestContext context) {
		Id id = Id.random();
		failPut = true;
		run(() -> client.processDeliveryReceipt(receipt(id)).compose(v -> outbox(id))
				.compose(v -> Future.<Void>failedFuture("expected outbox failure"), e -> Future.succeededFuture())
				.compose(v -> awaitSent()).compose(v -> drainListeners())
				.compose(v -> store.getMessage(id)).map(saved -> {
					context.verify(() -> {
						assertNull(saved);
						assertEquals(List.of("sent"), events);
						assertTrue(received.isEmpty());
						assertEquals(0, updates);
					});
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void earlyReceiptIsAppliedAfterTheOriginalMessageIsStored(VertxTestContext context) {
		Id id = Id.random();
		run(() -> client.processDeliveryReceipt(receipt(id)).compose(v -> {
			context.verify(() -> { assertEquals(0, updates); assertTrue(received.isEmpty()); });
			return store.putMessage(row(id)).compose(rid -> client.applyCachedDeliveryReceipt(id));
		}).compose(v -> client.applyCachedDeliveryReceipt(id)).compose(v -> awaitReceipt()).compose(v -> store.getMessage(id)).map(saved -> {
			context.verify(() -> {
				assertEquals(DeliveryStatus.RECIPIENT_UNKNOWN, saved.deliveryStatus());
				assertEquals(123L, saved.deliveryAt());
				assertEquals(1, updates);
				assertEquals(1, received.size());
			});
			return (Void) null;
		})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void aLateMissingLookupCannotLoseOrApplyTheReceiptTwice(VertxTestContext context) {
		Id id = Id.random();
		delayedMessage = id;
		lookup = Promise.promise();
		run(() -> {
			Future<Void> first = client.processDeliveryReceipt(receipt(id));
			return store.putMessage(row(id)).compose(rid -> client.applyCachedDeliveryReceipt(id))
					.compose(v -> awaitReceipt()).compose(v -> {
						context.verify(() -> {
							assertFalse(first.isComplete());
							assertEquals(1, received.size());
						});
						lookup.complete(false);
						return first;
					}).compose(v -> client.applyCachedDeliveryReceipt(id)).compose(v -> drainListeners()).map(v -> {
						context.verify(() -> {
							assertEquals(1, updates);
							assertEquals(1, received.size());
						});
						return (Void) null;
					});
		}).onComplete(context.succeedingThenComplete());
	}

	@Test
	void knownMessageReceiptDoesNotWaitForAnotherMessagesLookup(VertxTestContext context) {
		Id missing = Id.random();
		Id known = Id.random();
		delayedMessage = missing;
		lookup = Promise.promise();
		run(() -> store.putMessage(row(known)).compose(rid -> {
			Future<Void> pending = client.processDeliveryReceipt(receipt(missing));
			return client.processDeliveryReceipt(receipt(known)).compose(v -> awaitReceipt()).map(v -> {
				context.verify(() -> {
					assertFalse(pending.isComplete());
					assertEquals(List.of(known), received.stream().map(MessageDeliveryReceipt::getMessageId).toList());
				});
				lookup.complete(false);
				return (Void) null;
			}).compose(v -> pending);
		})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void workerCompletedLookupKeepsStatusProcessingOnTheClientContext(VertxTestContext context) {
		Id id = Id.random();
		delayedMessage = id;
		lookup = Promise.promise();
		StoredMessage message = row(id);
		run(() -> store.putMessage(message).compose(rid -> {
			Future<Void> processing = client.processDeliveryReceipt(receipt(id));
			CompletableFuture.runAsync(() -> lookup.complete(true));
			return processing;
		}).compose(v -> awaitReceipt()).map(v -> {
			context.verify(() -> {
				assertSame(clientContext, updateContext);
				assertEquals(List.of("receipt"), events);
			});
			return (Void) null;
		})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void unknownReceiptCreatesNeitherAMessageNorACallback(VertxTestContext context) {
		Id id = Id.random();
		run(() -> client.processDeliveryReceipt(receipt(id)).compose(v -> drainListeners()).compose(v -> store.getMessage(id)).map(saved -> {
			context.verify(() -> { assertNull(saved); assertEquals(0, updates); assertTrue(received.isEmpty()); });
			return (Void) null;
		})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void messageDeletedDuringLookupStillCompletesReceiptNotification(VertxTestContext context) {
		Id id = Id.random();
		delayedMessage = id;
		lookup = Promise.promise();
		run(() -> store.putMessage(row(id)).compose(rid -> {
			Future<Void> processing = client.processDeliveryReceipt(receipt(id));
			return store.removeMessages(List.of(rid)).compose(removed -> {
				lookup.complete(true);
				return processing;
			});
		}).compose(v -> awaitReceipt()).compose(v -> store.getMessage(id)).map(saved -> {
			context.verify(() -> {
				assertNull(saved);
				assertEquals(1, updates);
				assertEquals(1, received.size());
			});
			return (Void) null;
		})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void failedStatusWriteStillNotifiesWithoutRetryingTheClaimedEntry(VertxTestContext context) {
		Id id = Id.random();
		failUpdate = true;
		run(() -> store.putMessage(row(id)).compose(rid -> client.processDeliveryReceipt(receipt(id)))
				.compose(v -> Future.<Void>failedFuture("expected write failure"), e -> Future.succeededFuture())
				.compose(v -> awaitReceipt()).compose(v -> client.applyCachedDeliveryReceipt(id))
				.compose(v -> drainListeners()).compose(v -> store.getMessage(id)).map(saved -> {
					context.verify(() -> {
						assertEquals(1, updates);
						assertEquals(1, received.size());
						assertEquals(DeliveryStatus.UNDELIVERED, saved.deliveryStatus());
					});
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void earlyReceiptCacheIsBounded(VertxTestContext context) {
		Id first = Id.random();
		Id last = Id.random();
		run(() -> {
			Future<Void> chain = client.processDeliveryReceipt(receipt(first));
			for (int i = 0; i < 511; i++) {
				Id id = Id.random();
				chain = chain.compose(v -> client.processDeliveryReceipt(receipt(id)));
			}
			return chain.compose(v -> client.processDeliveryReceipt(receipt(last)))
					.compose(v -> store.putMessage(row(first)))
					.compose(rid -> client.applyCachedDeliveryReceipt(first))
					.compose(v -> store.putMessage(row(last)))
					.compose(rid -> client.applyCachedDeliveryReceipt(last)).compose(v -> awaitReceipt()).map(v -> {
						context.verify(() -> {
							assertEquals(1, received.size());
							assertEquals(last, received.get(0).getMessageId());
						});
						return (Void) null;
					});
		}).onComplete(context.succeedingThenComplete());
	}

	@Test
	void fullShutdownDiscardsEarlyReceipts(Vertx vertx, VertxTestContext context) {
		Id id = Id.random();
		run(() -> client.processDeliveryReceipt(receipt(id)).compose(v -> client.stopInternal())
				.compose(v -> store.open(vertx)).compose(v -> store.putMessage(row(id)))
				.compose(rid -> client.applyCachedDeliveryReceipt(id)).map(v -> {
					context.verify(() -> { assertEquals(0, updates); assertTrue(received.isEmpty()); });
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	private Future<Void> outboxHandshake(Id id, Id recipient, Handshake handshake) {
		BytesMessage message = new BytesMessage(id, recipient, Message.Type.HANDSHAKE_MESSAGE, handshake.getTimestamp(),
				handshake.serialize());
		message.setFrom(client.getUserId());
		message.setConversationId(recipient);
		try {
			java.lang.reflect.Method method = PhotonMessagingClient.class.getDeclaredMethod("processingOutboxMessage", BytesMessage.class);
			method.setAccessible(true);
			@SuppressWarnings("unchecked") Future<Void> result = (Future<Void>) method.invoke(client, message);
			return result;
		} catch (Exception e) { return Future.failedFuture(e); }
	}

	@Test
	void pendingFriendRequestOutboxWriteAppliesCachedReceiptOnRegistrationContext(VertxTestContext context) {
		Id messageId = Id.random();
		Id recipient = Id.random();
		friendPutGate = Promise.promise();
		foreignPutCompletion = true;
		run(() -> {
			Future<Void> writing = outboxHandshake(messageId, recipient, Handshake.friendRequest("hello", 100L));
			return client.processDeliveryReceipt(receipt(messageId)).compose(v -> {
				context.verify(() -> { assertFalse(writing.isComplete()); assertTrue(events.isEmpty()); });
				friendPutGate.complete();
				return writing;
			}).compose(v -> awaitFriendReceipt()).compose(v -> store.getFriendRequest(recipient)).map(saved -> {
				context.verify(() -> {
					assertSame(clientContext, updateContext);
					assertEquals(messageId, saved.outgoingMessageId());
					assertEquals(DeliveryStatus.RECIPIENT_UNKNOWN, saved.deliveryStatus());
					assertEquals(123L, saved.deliveryAt());
					assertEquals(List.of("friend-receipt"), events);
					assertEquals(List.of(recipient), friendReceiptUsers);
					assertTrue(received.isEmpty());
				});
				return (Void) null;
			});
		}).onComplete(context.succeedingThenComplete());
	}

	@Test
	void earlyReceiptForFriendRequestAcceptOutboxAppliesOnceAndUpdatesAcceptState(VertxTestContext context) {
		Id peer = Id.random();
		Id incomingId = Id.random();
		Id acceptId = Id.random();
		StoredFriendRequest incoming = new StoredFriendRequest(peer, peer, "hi", 100L, 100L, false, null, 0L,
				incomingId, null, DeliveryStatus.UNDELIVERED, null, 0L);
		run(() -> store.putFriendRequest(incoming)
				.compose(v -> client.processDeliveryReceipt(new MessageDeliveryReceipt(acceptId, DeliveryStatus.FEDERATION_REFUSED, "refused", 456L)))
				.compose(v -> {
					context.verify(() -> { assertEquals(0, friendUpdates); assertTrue(friendReceipts.isEmpty()); });
					return outboxHandshake(acceptId, peer, Handshake.friendRequestAccept(new byte[64], 200L));
				})
				.compose(v -> awaitFriendReceipt())
				.compose(v -> store.getFriendRequest(peer)).map(saved -> {
					context.verify(() -> {
						assertTrue(saved.accepted());
						assertEquals(client.getUserId(), saved.acceptedBy());
						assertEquals(incomingId, saved.incomingMessageId());
						assertEquals(acceptId, saved.outgoingMessageId());
						assertEquals(DeliveryStatus.FEDERATION_REFUSED, saved.deliveryStatus());
						assertEquals("refused", saved.deliveryReason());
						assertEquals(456L, saved.deliveryAt());
						assertEquals(1, friendUpdates);
						assertEquals(List.of(peer), friendReceiptUsers);
						assertTrue(received.isEmpty());
					});
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void selfOriginatedHandshakeOutboxDoesNotConsumeEarlyAcceptReceiptBeforePubackPersistence(VertxTestContext context) {
		Id peer = Id.random();
		long now = 500L;
		Id acceptId = DeviceOriginated.generateId(client.getDeviceId(), now);
		Id incomingId = Id.random();
		StoredFriendRequest incoming = new StoredFriendRequest(peer, peer, "hi", 100L, 100L, false, null, 0L,
				incomingId, null, DeliveryStatus.UNDELIVERED, null, 0L);
		run(() -> store.putFriendRequest(incoming)
				.compose(v -> client.processDeliveryReceipt(new MessageDeliveryReceipt(acceptId, DeliveryStatus.DELIVERED, null, 600L)))
				.compose(v -> outboxHandshake(acceptId, peer, Handshake.friendRequestAccept(new byte[64], now)))
				.compose(v -> drainListeners())
				.compose(v -> {
					context.verify(() -> {
						assertEquals(0, friendUpdates);
						assertTrue(friendReceipts.isEmpty());
					});
					return store.updateFriendRequestAccepted(peer, incomingId, client.getUserId(), 550L, 550L, acceptId)
							.compose(updated -> {
								context.verify(() -> assertTrue(updated));
								return client.applyCachedFriendRequestDeliveryReceipt(acceptId, peer);
							});
				})
				.compose(v -> awaitFriendReceipt())
				.compose(v -> store.getFriendRequest(peer)).map(saved -> {
					context.verify(() -> {
						assertTrue(saved.accepted());
						assertEquals(client.getUserId(), saved.acceptedBy());
						assertEquals(incomingId, saved.incomingMessageId());
						assertEquals(acceptId, saved.outgoingMessageId());
						assertEquals(DeliveryStatus.DELIVERED, saved.deliveryStatus());
						assertEquals(600L, saved.deliveryAt());
						assertEquals(1, friendUpdates);
					});
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void failedFriendRequestStatusWriteStillNotifiesUsingLookupUserId(VertxTestContext context) {
		Id peer = Id.random();
		Id messageId = Id.random();
		failFriendUpdate = true;
		StoredFriendRequest outgoing = new StoredFriendRequest(peer, client.getUserId(), "hi", 100L, 100L, false, null, 0L,
				null, messageId, DeliveryStatus.UNDELIVERED, null, 0L);
		run(() -> store.putFriendRequest(outgoing)
				.compose(v -> client.processDeliveryReceipt(receipt(messageId)))
				.compose(v -> Future.<Void>failedFuture("expected friend status write failure"), e -> Future.succeededFuture())
				.compose(v -> awaitFriendReceipt())
				.compose(v -> client.applyCachedFriendRequestDeliveryReceipt(messageId, peer))
				.compose(v -> drainListeners())
				.compose(v -> store.getFriendRequest(peer)).map(saved -> {
					context.verify(() -> {
						assertEquals(1, friendUpdates);
						assertEquals(List.of(peer), friendReceiptUsers);
						assertEquals(1, friendReceipts.size());
						assertEquals(DeliveryStatus.UNDELIVERED, saved.deliveryStatus());
					});
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void supersededFriendRequestDuringLookupDoesNotDispatchStaleReceipt(VertxTestContext context) {
		Id peer = Id.random();
		Id oldMessageId = Id.random();
		Id newMessageId = Id.random();
		delayedFriendMessage = oldMessageId;
		friendLookup = Promise.promise();
		StoredFriendRequest first = new StoredFriendRequest(peer, client.getUserId(), "first", 100L, 100L, false, null, 0L,
				null, oldMessageId, DeliveryStatus.UNDELIVERED, null, 0L);
		StoredFriendRequest resent = new StoredFriendRequest(peer, client.getUserId(), "second", 200L, 200L, false, null, 0L,
				null, newMessageId, DeliveryStatus.UNDELIVERED, null, 0L);
		run(() -> store.putFriendRequest(first).compose(v -> {
			Future<Void> processing = client.processDeliveryReceipt(receipt(oldMessageId));
			return store.putFriendRequest(resent).compose(vv -> {
				friendLookup.complete(peer);
				return processing;
			});
		}).compose(v -> drainListeners()).compose(v -> store.getFriendRequest(peer)).map(saved -> {
			context.verify(() -> {
				assertEquals(1, friendUpdates);
				assertTrue(friendReceipts.isEmpty());
				assertEquals(newMessageId, saved.outgoingMessageId());
				assertEquals(DeliveryStatus.UNDELIVERED, saved.deliveryStatus());
				assertEquals(0L, saved.deliveryAt());
			});
			return (Void) null;
		})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void lateMissingFriendRequestLookupCannotDoubleApplyReceipt(VertxTestContext context) {
		Id peer = Id.random();
		Id messageId = Id.random();
		delayedFriendMessage = messageId;
		friendLookup = Promise.promise();
		StoredFriendRequest outgoing = new StoredFriendRequest(peer, client.getUserId(), "hi", 100L, 100L, false, null, 0L,
				null, messageId, DeliveryStatus.UNDELIVERED, null, 0L);
		run(() -> {
			Future<Void> first = client.processDeliveryReceipt(receipt(messageId));
			return store.putFriendRequest(outgoing)
					.compose(v -> client.applyCachedFriendRequestDeliveryReceipt(messageId, peer))
					.compose(v -> awaitFriendReceipt()).compose(v -> {
						context.verify(() -> {
							assertFalse(first.isComplete());
							assertEquals(1, friendReceipts.size());
						});
						friendLookup.complete(null);
						return first;
					}).compose(v -> client.applyCachedFriendRequestDeliveryReceipt(messageId, peer))
					.compose(v -> drainListeners()).map(v -> {
						context.verify(() -> {
							assertEquals(1, friendUpdates);
							assertEquals(1, friendReceipts.size());
						});
						return (Void) null;
					});
		}).onComplete(context.succeedingThenComplete());
	}

	@Test
	void duplicateOutboxFriendRequestEchoPreservesSavedReceiptWhileResendResets(VertxTestContext context) {
		Id recipient = Id.random();
		Id firstId = Id.random();
		Id resendId = Id.random();
		Handshake first = Handshake.friendRequest("hello", 100L);
		Handshake resend = Handshake.friendRequest("hello again", 200L);
		run(() -> outboxHandshake(firstId, recipient, first)
				.compose(v -> client.processDeliveryReceipt(new MessageDeliveryReceipt(firstId, DeliveryStatus.DELIVERED, null, 150L)))
				.compose(v -> awaitFriendReceipt())
				// Replay of the exact same outbox envelope must preserve the saved receipt.
				.compose(v -> outboxHandshake(firstId, recipient, first))
				.compose(v -> store.getFriendRequest(recipient))
				.compose(afterReplay -> {
					context.verify(() -> {
						assertEquals(firstId, afterReplay.outgoingMessageId());
						assertEquals(DeliveryStatus.DELIVERED, afterReplay.deliveryStatus());
						assertEquals(150L, afterReplay.deliveryAt());
					});
					// Resend with a new messageId and newer createdAt replaces the row and resets delivery fields.
					return outboxHandshake(resendId, recipient, resend);
				})
				.compose(v -> client.processDeliveryReceipt(new MessageDeliveryReceipt(resendId, DeliveryStatus.DELIVERED, null, 250L)))
				// A delayed older echo arriving after the newer resend must not replace it or clear its receipt.
				.compose(v -> outboxHandshake(firstId, recipient, first))
				.compose(v -> store.getFriendRequest(recipient))
				.map(afterResend -> {
					context.verify(() -> {
						assertEquals(resendId, afterResend.outgoingMessageId());
						assertEquals("hello again", afterResend.hello());
						assertEquals(DeliveryStatus.DELIVERED, afterResend.deliveryStatus());
						assertEquals(250L, afterResend.deliveryAt());
					});
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void overlappingOutboxFriendRequestEchoesPreserveSavedReceipt(VertxTestContext context) {
		Id recipient = Id.random();
		Id messageId = Id.random();
		Handshake first = Handshake.friendRequest("hello", 100L);
		secondFriendPutGate = Promise.promise();
		run(() -> {
			// Start two overlapping deliveries of the same outbox envelope; the second blocks
			// right before its store write until after the first write and receipt have completed.
			Future<Void> copy1 = outboxHandshake(messageId, recipient, first);
			Future<Void> copy2 = outboxHandshake(messageId, recipient, first);
			return copy1
					.compose(v -> client.processDeliveryReceipt(new MessageDeliveryReceipt(messageId, DeliveryStatus.DELIVERED, null, 150L)))
					.compose(v -> awaitFriendReceipt())
					.compose(v -> {
						context.verify(() -> assertFalse(copy2.isComplete()));
						secondFriendPutGate.complete();
						return copy2;
					})
					.compose(v -> store.getFriendRequest(recipient))
					.map(saved -> {
						context.verify(() -> {
							assertEquals(2, friendPuts);
							assertEquals(messageId, saved.outgoingMessageId());
							assertEquals(DeliveryStatus.DELIVERED, saved.deliveryStatus());
							assertEquals(150L, saved.deliveryAt());
						});
						return (Void) null;
					});
		}).onComplete(context.succeedingThenComplete());
	}

	@Test
	void delayedIncomingAcceptDoesNotModifyReplacementRequestOrAddContact(VertxTestContext context) {
		Id peer = Id.random();
		Id originalId = Id.random();
		Id replacementId = Id.random();
		delayedContact = peer;
		contactGate = Promise.promise();
		StoredFriendRequest original = new StoredFriendRequest(peer, client.getUserId(), "first", 100L, 100L, false, null, 0L,
				null, originalId, DeliveryStatus.DELIVERED, null, 120L);
		StoredFriendRequest replacement = new StoredFriendRequest(peer, client.getUserId(), "second", 200L, 200L, false, null, 0L,
				null, replacementId, DeliveryStatus.UNDELIVERED, null, 0L);

		Handshake accept = Handshake.friendRequestAccept(new byte[Signature.PrivateKey.BYTES], 150L);
		accept.setFrom(peer);

		run(() -> store.putFriendRequest(original).compose(v -> {
			Future<Void> processing;
			try {
				java.lang.reflect.Method method = PhotonMessagingClient.class.getDeclaredMethod("processHandshake",
						Id.class, Handshake.class);
				method.setAccessible(true);
				@SuppressWarnings("unchecked")
				Future<Void> f = (Future<Void>) method.invoke(client, Id.random(), accept);
				processing = f;
			} catch (Exception e) {
				return Future.failedFuture(e);
			}
			// While contact(peer) is in flight, a resend replaces the friend request row.
			return store.putFriendRequest(replacement).compose(vv -> {
				contactGate.complete();
				return processing;
			});
		}).compose(v -> drainListeners())
				.compose(v -> Future.all(store.getFriendRequest(peer), store.getContact(peer)))
				.map(cf -> {
					StoredFriendRequest saved = cf.resultAt(0);
					Object contact = cf.resultAt(1);
					context.verify(() -> {
						assertFalse(saved.accepted());
						assertEquals(replacementId, saved.outgoingMessageId());
						assertEquals("second", saved.hello());
						assertEquals(DeliveryStatus.UNDELIVERED, saved.deliveryStatus());
						assertNull(contact);
						assertTrue(friendAcceptedUsers.isEmpty());
					});
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	@Test
	void replayedIncomingRequestBeforeContactSyncPreservesAcceptanceAndReceipt(VertxTestContext context) {
		Id peer = Id.random();
		Id origRequestId = Id.random();
		Id acceptId = Id.random();
		// Future-skewed sender timestamp so notInTheFuture() clamps createdAt to local now on receipt.
		long skewedSentAt = System.currentTimeMillis() + 60_000L;
		Handshake incomingRequest = Handshake.friendRequest("hi", skewedSentAt);
		incomingRequest.setFrom(peer);
		Handshake acceptEcho = Handshake.friendRequestAccept(new byte[Signature.PrivateKey.BYTES], System.currentTimeMillis());

		// Also verify persisted acceptance with an empty in-memory state and a future-skewed clock.
		Id peerCold = Id.random();
		Id coldRequestId = Id.random();
		Id coldAcceptId = Id.random();
		Handshake coldReplay = Handshake.friendRequest("hi cold", skewedSentAt);
		coldReplay.setFrom(peerCold);

		run(() -> invokeProcessHandshake(origRequestId, incomingRequest)
				.compose(v -> {
					// Pause a replay inside contact(peer) BEFORE acceptance is persisted.
					delayedContact = peer;
					contactGate = Promise.promise();
					Future<Void> pausedReplay = invokeProcessHandshake(origRequestId, incomingRequest);
					return outboxHandshake(acceptId, peer, acceptEcho)
							.compose(vv -> client.processDeliveryReceipt(
									new MessageDeliveryReceipt(acceptId, DeliveryStatus.DELIVERED, null, 150L)))
							.compose(vv -> awaitFriendReceipt())
							.compose(vv -> {
								// Advance local clock so when the paused replay resumes it clamps createdAt later.
								Promise<Void> pause = Promise.promise();
								clientContext.owner().setTimer(25, tid -> pause.complete());
								return pause.future();
							})
							.compose(vv -> {
								context.verify(() -> assertFalse(pausedReplay.isComplete()));
								contactGate.complete();
								return pausedReplay;
							});
				})
				.compose(v -> {
					long t0 = System.currentTimeMillis() - 100L;
					return store.putFriendRequest(new StoredFriendRequest(
							peerCold, peerCold, "hi cold", t0, t0, false, null, 0L,
							coldRequestId, null, DeliveryStatus.UNDELIVERED, null, 0L))
							.compose(vv -> store.updateFriendRequestAccepted(
									peerCold, coldRequestId, client.getUserId(), t0 + 10L, t0 + 10L, coldAcceptId))
							.compose(updated -> {
								context.verify(() -> assertTrue(updated));
								return store.updateFriendRequestDeliveryStatus(coldAcceptId, DeliveryStatus.DELIVERED, null, 650L);
							})
							.compose(vv -> invokeProcessHandshake(coldRequestId, coldReplay));
				})
				.compose(v -> drainListeners())
				.compose(v -> Future.all(store.getFriendRequest(peer), store.getFriendRequest(peerCold)))
				.map(cf -> {
					StoredFriendRequest savedPaused = cf.resultAt(0);
					StoredFriendRequest savedCold = cf.resultAt(1);
					context.verify(() -> {
						assertTrue(savedPaused.accepted());
						assertEquals(client.getUserId(), savedPaused.acceptedBy());
						assertEquals(origRequestId, savedPaused.incomingMessageId());
						assertEquals(acceptId, savedPaused.outgoingMessageId());
						assertEquals(DeliveryStatus.DELIVERED, savedPaused.deliveryStatus());
						assertEquals(150L, savedPaused.deliveryAt());

						assertTrue(savedCold.accepted());
						assertEquals(client.getUserId(), savedCold.acceptedBy());
						assertEquals(coldRequestId, savedCold.incomingMessageId());
						assertEquals(coldAcceptId, savedCold.outgoingMessageId());
						assertEquals(DeliveryStatus.DELIVERED, savedCold.deliveryStatus());
						assertEquals(650L, savedCold.deliveryAt());
					});
					return (Void) null;
				})).onComplete(context.succeedingThenComplete());
	}

	private Future<Void> invokeProcessHandshake(Id messageId, Handshake handshake) {
		try {
			java.lang.reflect.Method method = PhotonMessagingClient.class.getDeclaredMethod("processHandshake",
					Id.class, Handshake.class);
			method.setAccessible(true);
			@SuppressWarnings("unchecked")
			Future<Void> f = (Future<Void>) method.invoke(client, messageId, handshake);
			return f;
		} catch (Exception e) {
			return Future.failedFuture(e);
		}
	}

	@Test
	@Timeout(45)
	void unmatchedReceiptExpires(VertxTestContext context) throws Exception {
		Id id = Id.random();
		run(() -> client.processDeliveryReceipt(receipt(id))).toCompletionStage().toCompletableFuture().get();
		Thread.sleep(31_000);
		run(() -> store.putMessage(row(id)).compose(rid -> client.applyCachedDeliveryReceipt(id)).map(v -> {
			context.verify(() -> { assertEquals(0, updates); assertTrue(received.isEmpty()); });
			return (Void) null;
		})).onComplete(context.succeedingThenComplete());
	}
}
