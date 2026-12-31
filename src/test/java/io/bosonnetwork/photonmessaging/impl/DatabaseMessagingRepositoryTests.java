package io.bosonnetwork.photonmessaging.impl;

import net.datafaker.Faker;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.internal.ContextInternal;
import io.vertx.core.internal.VertxInternal;
import io.vertx.sqlclient.templates.SqlTemplate;

import io.bosonnetwork.Id;
import io.bosonnetwork.crypto.Random;
import io.bosonnetwork.photonmessaging.Channel;
import io.bosonnetwork.photonmessaging.Contact;
import io.bosonnetwork.photonmessaging.DeliveryStatus;
import io.bosonnetwork.photonmessaging.FriendRequest;
import io.bosonnetwork.photonmessaging.Message;
import io.bosonnetwork.photonmessaging.MessagingStore;
import io.bosonnetwork.photonmessaging.exceptions.RepositoryException;
import io.bosonnetwork.photonmessaging.impl.database.PostgresDatabase;
import io.bosonnetwork.photonmessaging.impl.database.SqliteDatabase;
import io.bosonnetwork.utils.FileUtils;
import io.bosonnetwork.vertx.VertxContext;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import io.vertx.junit5.Timeout;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ExtendWith(VertxExtension.class)
@SuppressWarnings("CodeBlock2Expr")
public class DatabaseMessagingRepositoryTests {
	private static final Path testRoot = Paths.get(System.getProperty("java.io.tmpdir"), "boson");
	private static final Path testDir = testRoot.resolve("photon-messaging-client").resolve("DatabaseMessagingRepositoryTests");

	private static PostgresqlServer pgServer;
	private static MessagingRepository postgres;
	private static MessagingRepository sqlite;
	private static final Faker faker = new Faker();

	private static final List<Arguments> dbs = new ArrayList<>();

	@BeforeAll
	static void setup(Vertx vertx, VertxTestContext context) throws Exception {
		FileUtils.deleteFile(testDir);
		Files.createDirectories(testDir);

		// Initialize Postgres
		Future<Integer> f1;
		try {
			pgServer = PostgresqlServer.start("photon_client", "test", "secret");
		} catch (Exception e) {
			System.err.println("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
			System.err.println("Start PostgreSQL container failed: " + e.getMessage());
			System.err.println("Check your Docker installation.");
			System.err.println("Skipping Postgres tests.");
			System.err.println("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
		}

		VertxContext vertxContext = VertxContext.ofCurrentOrNew(vertx);
		if (pgServer != null) {
			DatabaseStore pgStore = new PostgresDatabase(pgServer.getDatabaseUri(), 4, "photon_test");
			postgres = new MessagingRepository(pgStore);
			f1 = postgres.initialize(vertxContext, c -> null)
					.onSuccess(v -> dbs.add(Arguments.of("postgres", postgres)));
		} else {
			f1 = Future.succeededFuture(0);
		}

		// Initialize SQLite
		String sqliteUri = "jdbc:sqlite:" + testDir.resolve("client.db");
		DatabaseStore sqliteStore = new SqliteDatabase(sqliteUri, 1);
		sqlite = new MessagingRepository(sqliteStore);
		Future<Integer> f2 = sqlite.initialize(vertxContext, c -> null)
				.onSuccess(v -> dbs.add(Arguments.of("sqlite", sqlite)));

		Future.all(f1, f2).onComplete(context.succeedingThenComplete());
	}

	@AfterAll
	static void teardown(VertxTestContext context) {
		List<Future<Void>> futures = new ArrayList<>();
		if (sqlite != null) futures.add(sqlite.close());
		if (postgres != null) futures.add(postgres.close());

		Future.all(futures).onComplete(ar -> {
			if (pgServer != null)
				pgServer.stop();
			context.completeNow();
		});
	}

	static Stream<Arguments> databaseProvider() {
		return dbs.stream();
	}

	@BeforeEach
	void clearDatabase(Vertx vertx, VertxTestContext context) {
		List<Future<Void>> futures = new ArrayList<>();
		for (Arguments arg : dbs) {
			MessagingRepository repo = (MessagingRepository) arg.get()[1];
			futures.add(repo.clearContacts(0)
					.compose(v -> repo.clearFriendRequests())
					.compose(v -> repo.clearMessages()));
		}
		Future.all(futures).onComplete(context.succeedingThenComplete());
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testContactsRevision(String name, MessagingRepository repo, VertxTestContext context) {
		repo.getContactsRevision().onComplete(context.succeeding(rev -> {
			context.verify(() -> assertEquals(0, rev));
			repo.putContacts(123, List.of()).onComplete(context.succeeding(v -> {
				repo.getContactsRevision().onComplete(context.succeeding(rev2 -> {
					context.verify(() -> assertEquals(123, rev2));
					context.completeNow();
				}));
			}));
		}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testFriendLifecycle(String name, MessagingRepository repo, VertxTestContext context) {
		Id friendId = Id.random();
		Friend friend = new Friend(friendId, Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES),
				"Alice", "Remark", null, false, false,
				System.currentTimeMillis(), System.currentTimeMillis(), 1);

		repo.putContactLocally(friend).onComplete(context.succeeding(v1 -> {
			repo.getContact(friendId).onComplete(context.succeeding(c -> {
				context.verify(() -> {
					assertNotNull(c);
					assertTrue(c instanceof Friend);
					assertEquals("Alice", c.getName().orElseThrow());
				});

				repo.removeContactLocally(friendId).onComplete(context.succeeding(v2 -> {
					repo.getContact(friendId).onComplete(context.succeeding(c2 -> {
						context.verify(() -> assertNull(c2));
						context.completeNow();
					}));
				}));
			}));
		}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testChannelAndMembers(String name, MessagingRepository repo, VertxTestContext context) {
		Id channelId = Id.random();
		PhotonChannel channel = new PhotonChannel(channelId, Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES),
				Id.random(), Channel.Permission.PUBLIC, "Channel 1", "Notice", false,
				System.currentTimeMillis(), System.currentTimeMillis());

		Id m1 = Id.random();
		Id m2 = Id.random();
		Channel.Member member1 = new ChannelMember(m1, Channel.Role.MEMBER, System.currentTimeMillis());
		Channel.Member member2 = new ChannelMember(m2, Channel.Role.MEMBER, System.currentTimeMillis());

		repo.putContactLocally(channel)
				.compose(v -> repo.putChannelMembers(channelId, List.of(member1, member2)))
				.compose(v -> repo.getAllChannelMembers(channelId))
				.onComplete(context.succeeding(members -> {
					context.verify(() -> assertEquals(2, members.size()));

					repo.refillChannelMembers(channelId, List.of(member1))
							.compose(v -> repo.getAllChannelMembers(channelId))
							.onComplete(context.succeeding(members2 -> {
								context.verify(() -> assertEquals(1, members2.size()));
								context.completeNow();
							}));
				}));
	}

	// A channel the repository hands out loads its members on the client's context, whichever thread
	// asks: the channel's own bookkeeping is then updated there, beside the client's other work on it.
	@Test
	void channelMembersLoadOnTheClientContext(Vertx vertx) throws Exception {
		ContextInternal client = ((VertxInternal) vertx).createEventLoopContext();
		DatabaseStore store = new SqliteDatabase("jdbc:sqlite:" + testDir.resolve("client-context.db"), 1);
		MessagingRepository repo = new MessagingRepository(store);
		try {
			await(repo.initialize(VertxContext.of(client), c -> null));

			PhotonChannel channel = randomChannel();
			Channel.Member owner = new ChannelMember(channel.getOwnerId(), Channel.Role.OWNER, System.currentTimeMillis());
			await(repo.putContactLocally(channel).compose(v -> repo.putChannelMembers(channel.getId(), List.of(owner))));
			PhotonChannel stored = (PhotonChannel) await(repo.getContact(channel.getId()));
			assertNotNull(stored);

			// Asked from this (plain) thread; the load and its completion happen on the client's context.
			CompletableFuture<Boolean> onClient = new CompletableFuture<>();
			stored.tryLoadMembers().onComplete(ar -> onClient.complete(ar.succeeded() && client.isRunningOnContext()));
			assertTrue(onClient.get(10, TimeUnit.SECONDS), "the members were not loaded on the client's context");
			assertEquals(1, stored.size());
		} finally {
			await(repo.close());
		}
	}

	private static <T> T await(Future<T> future) throws Exception {
		return future.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
	}

	@Test
	void messageExistenceAndReceiptUpdatesDoNotLoadStoredMessages(Vertx vertx) throws Exception {
		DatabaseStore store = new SqliteDatabase("jdbc:sqlite:" + testDir.resolve("message-existence.db"), 1) {
			@Override
			public Future<StoredMessage> getMessage(Id messageId) {
				return Future.failedFuture(new AssertionError("Message existence must not load the stored message"));
			}
		};
		MessagingRepository repo = new MessagingRepository(store);
		try {
			await(repo.initialize(VertxContext.ofCurrentOrNew(vertx), c -> null));
			PhotonMessage<MessageContent> message = randomMessage(Id.random());
			assertFalse(await(repo.messageExists(message.getId())));
			await(repo.putMessage(message));
			assertTrue(await(repo.messageExists(message.getId())));
			assertEquals(message.getConversationId().orElseThrow(),
					await(repo.updateMessageDeliveryStatus(message.getId(), DeliveryStatus.DELIVERED, null, 123L)));
			await(repo.removeMessage(message.getRid()));
			assertFalse(await(repo.messageExists(message.getId())));
		} finally {
			await(repo.close());
		}
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	void testMessageExistenceForDeliveryReceipts(String name, MessagingRepository repo, VertxTestContext context) {
		Id id = Id.random();
		PhotonMessage<MessageContent> message = new PhotonMessage<>(id, Id.random(), Message.Type.CONTENT_MESSAGE,
				System.currentTimeMillis(), MessageContent.text("receipt correlation"));
		message.setConversationId(message.getRecipient());
		repo.messageExists(id).compose(exists -> {
			context.verify(() -> assertFalse(exists));
			return repo.putMessage(message);
		}).compose(v -> repo.messageExists(id)).compose(exists -> {
			context.verify(() -> assertTrue(exists));
			return repo.updateMessageDeliveryStatus(id, io.bosonnetwork.photonmessaging.DeliveryStatus.RECIPIENT_UNKNOWN, null, 123L);
		}).compose(v -> repo.removeMessage(message.getRid())).compose(v -> repo.messageExists(id))
				.onComplete(context.succeeding(exists -> {
					context.verify(() -> assertFalse(exists));
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	void deliveryStatusUpdateReturnsConversationIdOrNullForMissingMessage(String name, MessagingRepository repo,
			VertxTestContext context) {
		Id conversationId = Id.random();
		PhotonMessage<MessageContent> message = new PhotonMessage<>(Id.random(), Id.random(), Message.Type.CONTENT_MESSAGE,
				System.currentTimeMillis(), MessageContent.text("receipt update"));
		message.setConversationId(conversationId);

		repo.updateMessageDeliveryStatus(message.getId(), DeliveryStatus.EXPIRED, null, 123L).compose(id -> {
			context.verify(() -> assertNull(id));
			return repo.putMessage(message);
		}).compose(v -> repo.updateMessageDeliveryStatus(message.getId(), DeliveryStatus.EXPIRED, "expired", 123L))
				.compose(id -> {
					context.verify(() -> assertEquals(conversationId, id));
					return repo.removeMessage(message.getRid());
				}).compose(v -> repo.updateMessageDeliveryStatus(message.getId(), DeliveryStatus.DELIVERED, null, 456L))
				.onComplete(context.succeeding(id -> {
					context.verify(() -> assertNull(id));
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testStoredReceiptInformationSurvivesMessageLoading(String name, MessagingRepository repo, VertxTestContext context) {
		Id conversationId = Id.random();
		long createdAt = System.currentTimeMillis();
		PhotonMessage<MessageContent> message = new PhotonMessage<>(Id.random(), conversationId, Message.Type.CONTENT_MESSAGE,
				createdAt, MessageContent.text("stored delivery receipt"));
		message.setConversationId(conversationId);

		Future<Void> chain = repo.putMessage(message);
		for (DeliveryStatus status : DeliveryStatus.values()) {
			String reason = status == DeliveryStatus.UNDELIVERED || status == DeliveryStatus.DELIVERED ? null : status.name();
			long deliveryAt = status == DeliveryStatus.UNDELIVERED ? 0L : createdAt + status.value();
			chain = chain.compose(v -> repo.updateMessageDeliveryStatus(message.getId(), status, reason, deliveryAt))
					.compose(v -> repo.getMessagesBefore(conversationId, createdAt + 1, 10, 0))
					.compose(messages -> {
						context.verify(() -> {
							assertEquals(1, messages.size());
							Message loaded = messages.get(0);
							assertEquals(message.getId(), loaded.getId());
							assertEquals(status, loaded.getDeliveryStatus());
							assertEquals(reason, loaded.getDeliveryReason());
							assertEquals(deliveryAt, loaded.getDeliveryAt());
						});
						return repo.getMessagesInRange(conversationId, createdAt, createdAt + 1);
					}).map(messages -> {
						context.verify(() -> {
							assertEquals(1, messages.size());
							Message loaded = messages.get(0);
							assertEquals(status, loaded.getDeliveryStatus());
							assertEquals(reason, loaded.getDeliveryReason());
							assertEquals(deliveryAt, loaded.getDeliveryAt());
						});
						return (Void) null;
					});
		}
		chain.onComplete(context.succeedingThenComplete());
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testMessageHistory(String name, MessagingRepository repo, VertxTestContext context) {
		Id convId = Id.random();
		long baseTime = System.currentTimeMillis();

		// Insert 3 messages with same timestamp to test 'rid' stability
		List<Future<Void>> futures = new ArrayList<>();
		for (int i = 0; i < 3; i++) {
			Id mid = Id.random();
			MessageContent content = MessageContent.text("Msg " + i);
			PhotonMessage<MessageContent> msg = new PhotonMessage<>(mid, Id.random(), Message.Type.CONTENT_MESSAGE, baseTime, content);
			msg.setConversationId(convId);
			futures.add(repo.putMessage(msg));
		}

		Future.all(futures)
				.compose(v -> repo.getMessagesBefore(convId, System.currentTimeMillis(), 10, 0))
				.onComplete(context.succeeding(messages -> {
					context.verify(() -> {
						assertEquals(3, messages.size());
						// Verify rid-based ordering (stable)
						assertTrue(messages.get(0).getRid() < messages.get(1).getRid());
						assertTrue(messages.get(1).getRid() < messages.get(2).getRid());
					});
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testConversationJoin(String name, MessagingRepository repo, VertxTestContext context) {
		Id contactId = Id.random();
		Friend friend = new Friend(contactId, Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES),
				"Bob", null, null, false, false,
				System.currentTimeMillis(), System.currentTimeMillis(), 1);

		Id msgId = Id.random();
		MessageContent content = MessageContent.text("Last");
		PhotonMessage<MessageContent> msg = new PhotonMessage<>(msgId, Id.random(), Message.Type.CONTENT_MESSAGE, System.currentTimeMillis(), content);
		msg.setConversationId(contactId);

		repo.putContactLocally(friend)
				.compose(v -> repo.putMessage(msg))
				.compose(v -> repo.getConversation(contactId))
				.onComplete(context.succeeding(conv -> {
					context.verify(() -> {
						assertNotNull(conv);
						assertEquals("Bob", conv.getContact().getName().orElseThrow());
						assertEquals(msg.getReceivedAt(), conv.getUpdatedAt());
					});
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testCascadeDelete(String name, MessagingRepository repo, VertxTestContext context) {
		Id channelId = Id.random();
		PhotonChannel channel = new PhotonChannel(channelId, Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES),
				Id.random(), Channel.Permission.PUBLIC, "Cascade", "Notice", false,
				System.currentTimeMillis(), System.currentTimeMillis());
		Id m1 = Id.random();
		Channel.Member member1 = new ChannelMember(m1, Channel.Role.MEMBER, System.currentTimeMillis());

		repo.putContactLocally(channel)
				.compose(v -> repo.putChannelMembers(channelId, List.of(member1)))
				.compose(v -> {
					PhotonMessage<MessageContent> msg = randomMessage(channelId);
					return repo.putMessage(msg);
				})
				.compose(v -> {
					// Verify members and messages exist
					return repo.getAllChannelMembers(channelId).compose(members -> {
						assertEquals(1, members.size());
						return repo.getMessagesBefore(channelId, System.currentTimeMillis(), 10, 0);
					}).onSuccess(messages -> assertEquals(1, messages.size()));
				})
				.compose(v -> repo.removeContactLocally(channelId))
				.compose(v -> repo.getAllChannelMembers(channelId))
				.compose(members -> {
					context.verify(() -> assertEquals(0, members.size(), "Channel members should be Cascaded deleted"));
					return repo.getMessagesBefore(channelId, System.currentTimeMillis(), 10, 0);
				})
				.onComplete(context.succeeding(messages -> {
					context.verify(() -> assertEquals(0, messages.size(), "Messages should be Cascaded deleted"));
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testMessageManagement(String name, MessagingRepository repo, VertxTestContext context) {
		Id convId = Id.random();
		PhotonMessage<MessageContent> m1 = randomMessage(convId);
		PhotonMessage<MessageContent> m2 = randomMessage(convId);
		PhotonMessage<MessageContent> m3 = randomMessage(convId);

		repo.putMessage(m1)
				.compose(v -> repo.putMessage(m2))
				.compose(v -> repo.putMessage(m3))
				.compose(v -> {
					m1.setSentAt(System.currentTimeMillis() + 1000);
					return repo.updateMessageSentTime(m1);
				})
				.compose(v -> repo.getMessagesBefore(convId, System.currentTimeMillis(), 10, 0))
				.compose(messages -> {
					context.verify(() -> {
						assertEquals(3, messages.size());
						Message sentM1 = messages.stream().filter(m -> m.getId().equals(m1.getId())).findFirst().orElseThrow();
						assertEquals(m1.getSentAt(), sentM1.getSentAt());
					});
					return repo.removeMessages(List.of(m1.getRid()));
				})
				.compose(removed -> {
					context.verify(() -> assertTrue(removed));
					return repo.getMessagesBefore(convId, System.currentTimeMillis(), 10, 0);
				})
				.compose(messages -> {
					context.verify(() -> assertEquals(2, messages.size()));
					return repo.removeMessagesByConversation(convId);
				})
				.compose(removed -> {
					context.verify(() -> assertTrue(removed));
					return repo.getMessagesBefore(convId, System.currentTimeMillis(), 10, 0);
				})
				.onComplete(context.succeeding(messages -> {
					context.verify(() -> assertEquals(0, messages.size()));
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testChannelManagement(String name, MessagingRepository repo, Vertx vertx, VertxTestContext context) {
		PhotonChannel channel = randomChannel();
		Id c1Id = Id.random();
		Id c2Id = Id.random();
		Channel.Member m1 = new ChannelMember(c1Id, Channel.Role.MEMBER, System.currentTimeMillis());
		Channel.Member m2 = new ChannelMember(c2Id, Channel.Role.MEMBER, System.currentTimeMillis());

		repo.putContactLocally(channel)
				.compose(v -> repo.putChannelMembers(channel.getId(), List.of(m1, m2)))
				.compose(v -> repo.updateChannelMembersRole(channel.getId(), List.of(c1Id), Channel.Role.MODERATOR))
				.compose(success -> {
					context.verify(() -> assertTrue(success));
					return repo.getChannelMember(channel.getId(), c1Id);
				})
				.compose(member -> {
					context.verify(() -> {
						assertNotNull(member);
						assertEquals(Channel.Role.MODERATOR, member.getRole());
					});
					Id newOwner = Id.random();
					return repo.updateChannelOwnership(channel.getId(), channel.getOwnerId(), newOwner);
				})
				.compose(v -> repo.getContact(channel.getId()))
				.compose(c -> {
					context.verify(() -> {
						assertNotNull(c);
						assertEquals(Channel.Permission.PUBLIC, ((Channel) c).getPermission());
					});
					return repo.removeChannelMembers(channel.getId(), List.of(c2Id));
				})
				.compose(success -> {
					context.verify(() -> assertTrue(success));
					return repo.getAllChannelMembers(channel.getId());
				})
				.onComplete(context.succeeding(members -> {
					context.verify(() -> {
						assertTrue(members.size() >= 1);
					});
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testConversationManagement(String name, MessagingRepository repo, VertxTestContext context) {
		Id c1Id = Id.random();
		Id c2Id = Id.random();
		Friend f1 = new Friend(c1Id, Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES), "Alice", null, null, false, false, System.currentTimeMillis(), System.currentTimeMillis(), 1);
		Friend f2 = new Friend(c2Id, Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES), "Bob", null, null, false, false, System.currentTimeMillis(), System.currentTimeMillis(), 1);

		repo.putContactLocally(f1)
				.compose(v -> repo.putContactLocally(f2))
				.compose(v -> repo.putMessage(randomMessage(c1Id)))
				.compose(v -> repo.putMessage(randomMessage(c2Id)))
				.compose(v -> repo.getAllConversations())
				.compose(conversations -> {
					context.verify(() -> assertEquals(2, conversations.size()));
					return repo.removeConversations(List.of(c1Id));
				})
				.compose(success -> {
					context.verify(() -> assertTrue(success));
					return repo.getConversation(c1Id);
				})
				.compose(conv -> {
					context.verify(() -> assertNull(conv));
					return repo.removeConversation(c2Id);
				})
				.compose(success -> {
					context.verify(() -> assertTrue(success));
					return repo.getAllConversations();
				})
				.onComplete(context.succeeding(conversations -> {
					context.verify(() -> assertEquals(0, conversations.size()));
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testChannelMemberRetrieval(String name, MessagingRepository repo, VertxTestContext context) {
		PhotonChannel channel = randomChannel();
		Id m1Id = Id.random();
		Id m2Id = Id.random();
		Channel.Member m1 = new ChannelMember(m1Id, Channel.Role.MEMBER, System.currentTimeMillis());
		Channel.Member m2 = new ChannelMember(m2Id, Channel.Role.MEMBER, System.currentTimeMillis());

		repo.putContactLocally(channel)
				.compose(v -> repo.putChannelMembers(channel.getId(), List.of(m1, m2)))
				.compose(v -> repo.getChannelMember(channel.getId(), m1Id))
				.compose(member -> {
					context.verify(() -> {
						assertNotNull(member);
						assertEquals(m1Id, member.getId());
					});
					return repo.getChannelMembers(channel.getId(), List.of(m2Id));
				})
				.onComplete(context.succeeding(members -> {
					context.verify(() -> {
						assertEquals(1, members.size());
						assertEquals(m2Id, members.get(0).getId());
					});
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testConversationUpdateOnMessage(String name, MessagingRepository repo, VertxTestContext context) {
		Id convId = Id.random();
		Friend friend = new Friend(convId, Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES), "Alice", null, null, false, false, System.currentTimeMillis(), System.currentTimeMillis(), 1);
		PhotonMessage<MessageContent> m1 = randomMessage(convId);
		long time1 = m1.getReceivedAt();

		repo.putContactLocally(friend)
				.compose(v -> repo.putMessage(m1))
				.compose(v -> repo.getConversation(convId))
				.compose(conv -> {
					context.verify(() -> {
						assertNotNull(conv);
						assertEquals(time1, conv.getUpdatedAt());
					});
					PhotonMessage<MessageContent> m2 = randomMessage(convId);
					m2.received(time1 + 5000);
					return repo.putMessage(m2).map(m2.getReceivedAt());
				})
				.compose(time2 -> repo.getConversation(convId).map(conv -> Map.entry(time2, conv)))
				.onComplete(context.succeeding(entry -> {
					context.verify(() -> {
						assertEquals(entry.getKey(), entry.getValue().getUpdatedAt());
					});
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testFullContactSyncScenario(String name, MessagingRepository repo, VertxTestContext context) {
		Friend f1 = randomFriend();
		PhotonChannel c1 = randomChannel();
		List<Contact> contacts = List.of(f1, c1);
		int newRevision = 10;

		repo.putContacts(newRevision, contacts)
				.compose(v -> repo.getContactsRevision())
				.compose(rev -> {
					context.verify(() -> assertEquals(newRevision, rev));
					return repo.getAllContacts();
				})
				.onComplete(context.succeeding(all -> {
					context.verify(() -> {
						assertEquals(2, all.size());
						assertTrue(all.stream().anyMatch(c -> c.getId().equals(f1.getId())));
						assertTrue(all.stream().anyMatch(c -> c.getId().equals(c1.getId())));

						Contact fetchedC1 = all.stream().filter(c -> c.getId().equals(c1.getId())).findFirst().orElseThrow();
						assertTrue(fetchedC1 instanceof Channel);
						assertEquals(c1.getOwnerId(), ((Channel) fetchedC1).getOwnerId());
					});
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testFriendRequestAcceptanceFlow(String name, MessagingRepository repo, VertxTestContext context) {
		Id userId = Id.random();
		Id initiatorId = Id.random();
		FriendRequest request = new PhotonFriendRequest(userId, initiatorId, faker.lorem().sentence(), Id.random());

		repo.putFriendRequest(request)
				.compose(v -> repo.getFriendRequest(userId))
				.compose(fr -> {
					context.verify(() -> {
						assertNotNull(fr);
						assertTrue(fr.getHello().length() > 0);
					});
					PhotonFriendRequest fri = (PhotonFriendRequest) fr;
					fri.accept(userId);
					return repo.putFriendRequest(fri);
				})
				.compose(v -> {
					Friend friend = new Friend(userId, Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES), "Alice", null, null, false, false, System.currentTimeMillis(), System.currentTimeMillis(), 1);
					return repo.putContacts(2, List.of(friend));
				})
				.compose(v -> repo.getContact(userId))
				.onComplete(context.succeeding(contact -> {
					context.verify(() -> {
						assertNotNull(contact);
						assertTrue(contact instanceof Friend);
						assertEquals(userId, contact.getId());
					});
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testFriendRequestRoundTrip(String name, MessagingRepository repo, VertxTestContext context) {
		Id userId = Id.random();
		Id initiatorId = Id.random();
		Id outgoingMessageId = Id.random();
		Id noHelloMessageId = Id.random();
		Id incomingMessageId = Id.random();
		PhotonFriendRequest request = new PhotonFriendRequest(userId, initiatorId, "Hello", 1000, 2000, outgoingMessageId);
		PhotonFriendRequest noHello = new PhotonFriendRequest(Id.random(), initiatorId, null, 1500, 1500, noHelloMessageId);

		repo.getFriendRequest(userId)
				.compose(missing -> {
					context.verify(() -> assertNull(missing));
					return repo.putFriendRequest(request);
				})
				.compose(v -> repo.putFriendRequest(noHello))
				.compose(v -> repo.getFriendRequest(userId))
				.compose(fr -> {
					context.verify(() -> {
						assertNotNull(fr);
						assertEquals(userId, fr.getUserId());
						assertEquals(initiatorId, fr.getInitiatorId());
						assertTrue(fr.isOutgoing());
						assertEquals("Hello", fr.getHello());
						assertEquals(1000, fr.getCreatedAt());
						assertEquals(2000, fr.getUpdatedAt());
						assertFalse(fr.isAccepted());
						assertEquals(0, fr.getAcceptedAt());
						assertEquals(outgoingMessageId, fr.getMessageId());
						assertEquals(DeliveryStatus.UNDELIVERED, fr.getDeliveryStatus());
						assertNull(fr.getDeliveryReason());
						assertEquals(0, fr.getDeliveryAt());
					});
					return repo.getFriendRequest(noHello.getUserId());
				})
				.compose(fr -> {
					context.verify(() -> {
						assertNotNull(fr);
						assertNull(fr.getHello());
						assertEquals(noHelloMessageId, fr.getMessageId());
					});
					// Putting an existing request again updates it in place.
					request.accept(userId, 3000);
					return repo.putFriendRequest(request);
				})
				.compose(v -> repo.getFriendRequest(userId))
				.compose(fr -> {
					PhotonFriendRequest pfr = (PhotonFriendRequest) fr;
					context.verify(() -> {
						assertNotNull(pfr);
						assertTrue(pfr.isAccepted());
						assertEquals(userId, pfr.getAcceptedBy());
						assertEquals(3000, pfr.getAcceptedAt());
						assertEquals(3000, pfr.getUpdatedAt());
						assertEquals(1000, pfr.getCreatedAt());
						assertEquals("Hello", pfr.getHello());
						assertNull(pfr.getIncomingMessageId());
						assertEquals(outgoingMessageId, pfr.getOutgoingMessageId());
						assertEquals(outgoingMessageId, pfr.getMessageId());
					});
					// A new request from the other side replaces the accepted outgoing one entirely:
					// direction, greeting, times, messageId and state.
					return repo.putFriendRequest(new PhotonFriendRequest(userId, userId, "Hello back", 5000, 5000, incomingMessageId));
				})
				.compose(v -> repo.getFriendRequest(userId))
				.compose(fr -> {
					PhotonFriendRequest pfr = (PhotonFriendRequest) fr;
					context.verify(() -> {
						assertNotNull(pfr);
						assertEquals(userId, pfr.getInitiatorId());
						assertFalse(pfr.isOutgoing());
						assertEquals("Hello back", pfr.getHello());
						assertEquals(5000, pfr.getCreatedAt());
						assertEquals(5000, pfr.getUpdatedAt());
						assertFalse(pfr.isAccepted());
						assertNull(pfr.getAcceptedBy());
						assertEquals(0, pfr.getAcceptedAt());
						assertEquals(incomingMessageId, pfr.getIncomingMessageId());
						assertNull(pfr.getOutgoingMessageId());
						assertEquals(incomingMessageId, pfr.getMessageId());
						assertEquals(DeliveryStatus.UNDELIVERED, fr.getDeliveryStatus());
						assertNull(fr.getDeliveryReason());
						assertEquals(0, fr.getDeliveryAt());
					});
					return repo.getFriendRequests();
				})
				.onComplete(context.succeeding(list -> {
					// Still one record per user.
					context.verify(() -> assertEquals(1,
							list.stream().filter(fr -> fr.getUserId().equals(userId)).count()));
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testFriendRequestDeliveryReceiptPersistenceAndFilters(String name, MessagingRepository repo, VertxTestContext context) {
		Id self = Id.random();
		Id bob = Id.random();
		Id carol = Id.random();
		Id dave = Id.random();
		Id outgoingMessageId = Id.random();
		Id resentMessageId = Id.random();
		Id incomingAcceptMessageId = Id.random();

		// Outgoing request to bob; two incoming unaccepted requests (carol, dave) sharing bob's messageId
		// must insert without unique-constraint failure and must never match receipt queries.
		PhotonFriendRequest outgoing = new PhotonFriendRequest(bob, self, "hello bob", 1000, 1500, outgoingMessageId);
		PhotonFriendRequest incomingCarol = new PhotonFriendRequest(carol, carol, "from carol", 2000, 2000, outgoingMessageId);
		PhotonFriendRequest incomingDave = new PhotonFriendRequest(dave, dave, "from dave", 2500, 2500, outgoingMessageId);

		repo.putFriendRequest(outgoing)
				.compose(v -> repo.putFriendRequest(incomingCarol))
				.compose(v -> repo.putFriendRequest(incomingDave))
				.compose(v -> repo.getFriendRequestUserIdByMessageId(outgoingMessageId))
				.compose(found -> {
					context.verify(() -> assertEquals(bob, found));
					return repo.updateFriendRequestDeliveryStatus(outgoingMessageId, DeliveryStatus.DELIVERED, null, 3000L);
				})
				.compose(updatedUser -> {
					context.verify(() -> assertEquals(bob, updatedUser));
					return Future.all(repo.getFriendRequest(bob), repo.getFriendRequest(carol), repo.getFriendRequest(dave));
				})
				.compose(cf -> {
					FriendRequest bobFr = cf.resultAt(0);
					FriendRequest carolFr = cf.resultAt(1);
					FriendRequest daveFr = cf.resultAt(2);
					context.verify(() -> {
						assertEquals(DeliveryStatus.DELIVERED, bobFr.getDeliveryStatus());
						assertNull(bobFr.getDeliveryReason());
						assertEquals(3000L, bobFr.getDeliveryAt());
						assertEquals(1500L, bobFr.getUpdatedAt(), "delivery receipt must not change updatedAt");
						assertEquals(DeliveryStatus.UNDELIVERED, carolFr.getDeliveryStatus());
						assertEquals(0L, carolFr.getDeliveryAt());
						assertEquals(DeliveryStatus.UNDELIVERED, daveFr.getDeliveryStatus());
						assertEquals(0L, daveFr.getDeliveryAt());
					});
					// Receiver-of-accept update with wrong expectedMessageId does not apply.
					return repo.updateFriendRequestAccepted(bob, Id.random(), bob, 4000L, 4000L);
				})
				.compose(mismatched -> {
					context.verify(() -> assertFalse(mismatched));
					// Receiver-of-accept update with matching expectedMessageId preserves outgoing messageId and delivery status.
					return repo.updateFriendRequestAccepted(bob, outgoingMessageId, bob, 4000L, 4000L);
				})
				.compose(updated -> {
					context.verify(() -> assertTrue(updated));
					// Already-accepted row rejects a duplicate accept update.
					return repo.updateFriendRequestAccepted(bob, outgoingMessageId, bob, 4500L, 4500L);
				})
				.compose(duplicate -> {
					context.verify(() -> assertFalse(duplicate));
					return repo.getFriendRequest(bob);
				})
				.compose(bobAccepted -> {
					PhotonFriendRequest bobFr = (PhotonFriendRequest) bobAccepted;
					context.verify(() -> {
						assertTrue(bobFr.isAccepted());
						assertEquals(bob, bobFr.getAcceptedBy());
						assertEquals(4000L, bobFr.getAcceptedAt());
						assertEquals(4000L, bobFr.getUpdatedAt());
						assertNull(bobFr.getIncomingMessageId());
						assertEquals(outgoingMessageId, bobFr.getOutgoingMessageId());
						assertEquals(outgoingMessageId, bobFr.getMessageId());
						assertEquals(DeliveryStatus.DELIVERED, bobFr.getDeliveryStatus());
						assertEquals(3000L, bobFr.getDeliveryAt());
					});
					// Resend replaces messageId and resets delivery fields; stale receipt is ignored.
					return repo.putFriendRequest(new PhotonFriendRequest(bob, self, "resend", 5000L, 5000L, resentMessageId));
				})
				.compose(v -> repo.updateFriendRequestDeliveryStatus(outgoingMessageId, DeliveryStatus.EXPIRED, "stale", 6000L))
				.compose(stale -> {
					context.verify(() -> assertNull(stale));
					return repo.getFriendRequest(bob);
				})
				.compose(bobResent -> {
					context.verify(() -> {
						assertEquals(resentMessageId, bobResent.getMessageId());
						assertEquals(DeliveryStatus.UNDELIVERED, bobResent.getDeliveryStatus());
						assertEquals(0L, bobResent.getDeliveryAt());
					});
					// Mark resent delivered, then verify same-message replay and older same-initiator echo are ignored atomically.
					return repo.updateFriendRequestDeliveryStatus(resentMessageId, DeliveryStatus.DELIVERED, null, 6100L);
				})
				.compose(v -> repo.putFriendRequest(new PhotonFriendRequest(bob, self, "resend", 5000L, 5000L, resentMessageId)))
				.compose(v -> repo.putFriendRequest(new PhotonFriendRequest(bob, self, "stale old echo", 4000L, 4000L, Id.random())))
				.compose(v -> repo.getFriendRequest(bob))
				.compose(bobAfterReplay -> {
					context.verify(() -> {
						assertEquals(resentMessageId, bobAfterReplay.getMessageId());
						assertEquals("resend", bobAfterReplay.getHello());
						assertEquals(DeliveryStatus.DELIVERED, bobAfterReplay.getDeliveryStatus());
						assertEquals(6100L, bobAfterReplay.getDeliveryAt());
					});
					// Reverse-direction request still replaces regardless of an older createdAt.
					return repo.putFriendRequest(new PhotonFriendRequest(bob, bob, "reverse hello", 1000L, 1000L, Id.random()));
				})
				.compose(v -> repo.getFriendRequest(bob))
				.compose(bobReversed -> {
					context.verify(() -> {
						assertFalse(bobReversed.isOutgoing());
						assertEquals("reverse hello", bobReversed.getHello());
						assertEquals(DeliveryStatus.UNDELIVERED, bobReversed.getDeliveryStatus());
						assertEquals(0L, bobReversed.getDeliveryAt());
					});
					// Sender-of-accept update with mismatched expectedMessageId does not mutate carol's row.
					return repo.updateFriendRequestAccepted(carol, Id.random(), self, 7000L, 7000L, incomingAcceptMessageId);
				})
				.compose(mismatchedCarol -> {
					context.verify(() -> assertFalse(mismatchedCarol));
					// Sender-of-accept update on incoming request sets outgoingMessageId while keeping incomingMessageId.
					return repo.updateFriendRequestAccepted(carol, outgoingMessageId, self, 7000L, 7000L, incomingAcceptMessageId);
				})
				.compose(updatedCarolAccept -> {
					context.verify(() -> assertTrue(updatedCarolAccept));
					return repo.getFriendRequestUserIdByMessageId(incomingAcceptMessageId);
				})
				.compose(foundCarol -> {
					context.verify(() -> assertEquals(carol, foundCarol));
					return repo.updateFriendRequestDeliveryStatus(incomingAcceptMessageId, DeliveryStatus.FEDERATION_REFUSED, "refused", 8000L);
				})
				.compose(updatedCarol -> {
					context.verify(() -> assertEquals(carol, updatedCarol));
					return repo.getFriendRequest(carol);
				})
				.compose(carolFr -> {
					PhotonFriendRequest pfr = (PhotonFriendRequest) carolFr;
					context.verify(() -> {
						assertTrue(pfr.isAccepted());
						assertEquals(self, pfr.getAcceptedBy());
						assertEquals(7000L, pfr.getAcceptedAt());
						assertEquals(7000L, pfr.getUpdatedAt());
						assertEquals(outgoingMessageId, pfr.getIncomingMessageId());
						assertEquals(incomingAcceptMessageId, pfr.getOutgoingMessageId());
						assertEquals(incomingAcceptMessageId, pfr.getMessageId());
						assertEquals(DeliveryStatus.FEDERATION_REFUSED, pfr.getDeliveryStatus());
						assertEquals("refused", pfr.getDeliveryReason());
						assertEquals(8000L, pfr.getDeliveryAt());
					});
					// Replaying the original incoming request (whether same createdAt=2000 or a later clamped
					// createdAt=8500 from a future-skewed sender clock) must not erase acceptance or receipt.
					return repo.putFriendRequest(new PhotonFriendRequest(carol, carol, "from carol", 2000, 8500, outgoingMessageId))
							.compose(v -> repo.putFriendRequest(new PhotonFriendRequest(carol, carol, "from carol", 8500, 8500, outgoingMessageId)));
				})
				.compose(v -> repo.getFriendRequest(carol))
				.compose(carolAfterReplay -> {
					PhotonFriendRequest pfr = (PhotonFriendRequest) carolAfterReplay;
					context.verify(() -> {
						assertTrue(pfr.isAccepted());
						assertEquals(self, pfr.getAcceptedBy());
						assertEquals(outgoingMessageId, pfr.getIncomingMessageId());
						assertEquals(incomingAcceptMessageId, pfr.getOutgoingMessageId());
						assertEquals(incomingAcceptMessageId, pfr.getMessageId());
						assertEquals(DeliveryStatus.FEDERATION_REFUSED, pfr.getDeliveryStatus());
						assertEquals("refused", pfr.getDeliveryReason());
						assertEquals(8000L, pfr.getDeliveryAt());
					});
					// A genuinely newer incoming request (strictly greater createdAt) still replaces the row.
					return repo.putFriendRequest(new PhotonFriendRequest(carol, carol, "from carol again", 9000, 9000, resentMessageId));
				})
				.compose(v -> repo.getFriendRequest(carol))
				.onComplete(context.succeeding(carolNewer -> {
					PhotonFriendRequest pfr = (PhotonFriendRequest) carolNewer;
					context.verify(() -> {
						assertFalse(pfr.isAccepted());
						assertNull(pfr.getAcceptedBy());
						assertEquals(resentMessageId, pfr.getIncomingMessageId());
						assertNull(pfr.getOutgoingMessageId());
						assertEquals(resentMessageId, pfr.getMessageId());
						assertEquals("from carol again", pfr.getHello());
						assertEquals(DeliveryStatus.UNDELIVERED, pfr.getDeliveryStatus());
						assertEquals(0L, pfr.getDeliveryAt());
					});
					context.completeNow();
				}));
	}

	static Stream<Arguments> migrationBackends() {
		if (pgServer != null)
			return Stream.of(Arguments.of("sqlite", false), Arguments.of("sqlite", true),
					Arguments.of("postgres", false), Arguments.of("postgres", true));
		return Stream.of(Arguments.of("sqlite", false), Arguments.of("sqlite", true));
	}

	@ParameterizedTest(name = "{0}, empty={1}")
	@MethodSource("migrationBackends")
	void friendRequestMigrationBackfillsNonNullMessageIds(String backend, boolean empty, Vertx vertx,
			@TempDir Path directory) throws Exception {
		Path legacyScripts = Files.createDirectories(directory.resolve("legacy-" + backend + "-" + empty));
		for (String script : List.of("1_initial_schema.sql", "2_delivery_failures.sql")) {
			try (InputStream in = getClass().getResourceAsStream("/io/bosonnetwork/photonmessaging/db/" + backend + "/" + script)) {
				Files.copy(in, legacyScripts.resolve(script));
			}
		}

		String schema = empty ? "fr_mig_empty" : "fr_mig_populated";
		Id alice = Id.random();
		Id bob = Id.random();
		Id carol = Id.random();
		Id self = Id.random();

		DatabaseStore legacyStore = createMigrationStore(backend, directory, schema, legacyScripts);
		try {
			assertEquals(2, await(legacyStore.open(vertx)));
			if (!empty) {
				await(legacyStore.withTransaction(c -> SqlTemplate.forUpdate(c, """
						INSERT INTO friend_requests (id, initiator, hello, created_at, updated_at, accepted, accepted_at)
						VALUES (#{id}, #{initiator}, #{hello}, #{createdAt}, #{updatedAt}, #{accepted}, #{acceptedAt})
						""").execute(Map.of(
						"id", alice.bytesUnsafe(), "initiator", alice.bytesUnsafe(), "hello", "hi from alice",
						"createdAt", 1000L, "updatedAt", 1000L, "accepted", false, "acceptedAt", 0L))
						.compose(r -> SqlTemplate.forUpdate(c, """
								INSERT INTO friend_requests (id, initiator, hello, created_at, updated_at, accepted, accepted_at)
								VALUES (#{id}, #{initiator}, #{hello}, #{createdAt}, #{updatedAt}, #{accepted}, #{acceptedAt})
								""").execute(Map.of(
								"id", bob.bytesUnsafe(), "initiator", self.bytesUnsafe(), "hello", "hi bob",
								"createdAt", 2000L, "updatedAt", 2000L, "accepted", true, "acceptedAt", 2500L)))
						.compose(r -> SqlTemplate.forUpdate(c, """
								INSERT INTO friend_requests (id, initiator, hello, created_at, updated_at, accepted, accepted_at)
								VALUES (#{id}, #{initiator}, #{hello}, #{createdAt}, #{updatedAt}, #{accepted}, #{acceptedAt})
								""").execute(Map.of(
								"id", carol.bytesUnsafe(), "initiator", carol.bytesUnsafe(), "hello", "hi from carol",
								"createdAt", 3000L, "updatedAt", 3500L, "accepted", true, "acceptedAt", 3500L)))
						.<Void>mapEmpty()));
			}
		} finally {
			await(legacyStore.close());
		}

		DatabaseStore migratedStore = createMigrationStore(backend, directory, schema, null);
		Id migratedAliceId = null;
		Id migratedBobId = null;
		Id migratedCarolInId = null;
		Id migratedCarolOutId = null;
		try {
			assertEquals(3, await(migratedStore.open(vertx)));
			MessagingRepository migratedRepo = new MessagingRepository(migratedStore);
			List<FriendRequest> rows = await(migratedRepo.getFriendRequests());
			if (empty) {
				assertTrue(rows.isEmpty());
			} else {
				assertEquals(3, rows.size());
				PhotonFriendRequest restoredAlice = (PhotonFriendRequest) await(migratedRepo.getFriendRequest(alice));
				PhotonFriendRequest restoredBob = (PhotonFriendRequest) await(migratedRepo.getFriendRequest(bob));
				PhotonFriendRequest restoredCarol = (PhotonFriendRequest) await(migratedRepo.getFriendRequest(carol));
				assertNotNull(restoredAlice);
				assertNotNull(restoredBob);
				assertNotNull(restoredCarol);
				// Incoming pending: incomingMessageId backfilled, outgoingMessageId null, acceptedBy null.
				assertNotNull(restoredAlice.getIncomingMessageId());
				assertNull(restoredAlice.getOutgoingMessageId());
				assertEquals(restoredAlice.getIncomingMessageId(), restoredAlice.getMessageId());
				assertNull(restoredAlice.getAcceptedBy());
				assertEquals("hi from alice", restoredAlice.getHello());
				assertEquals(DeliveryStatus.UNDELIVERED, restoredAlice.getDeliveryStatus());
				assertNull(restoredAlice.getDeliveryReason());
				assertEquals(0L, restoredAlice.getDeliveryAt());
				// Outgoing accepted: outgoingMessageId backfilled, incomingMessageId null, acceptedBy == bob.
				assertNull(restoredBob.getIncomingMessageId());
				assertNotNull(restoredBob.getOutgoingMessageId());
				assertEquals(restoredBob.getOutgoingMessageId(), restoredBob.getMessageId());
				assertTrue(restoredBob.isAccepted());
				assertEquals(bob, restoredBob.getAcceptedBy());
				assertEquals(2500L, restoredBob.getAcceptedAt());
				assertEquals(DeliveryStatus.UNDELIVERED, restoredBob.getDeliveryStatus());
				assertNull(restoredBob.getDeliveryReason());
				assertEquals(0L, restoredBob.getDeliveryAt());
				// Incoming accepted: both incomingMessageId and outgoingMessageId backfilled distinctly.
				assertTrue(restoredCarol.isAccepted());
				assertNull(restoredCarol.getAcceptedBy());
				assertNotNull(restoredCarol.getIncomingMessageId());
				assertNotNull(restoredCarol.getOutgoingMessageId());
				assertNotEquals(restoredCarol.getIncomingMessageId(), restoredCarol.getOutgoingMessageId());
				assertEquals(restoredCarol.getOutgoingMessageId(), restoredCarol.getMessageId());
				assertNotEquals(restoredAlice.getMessageId(), restoredBob.getMessageId());
				migratedAliceId = restoredAlice.getMessageId();
				migratedBobId = restoredBob.getMessageId();
				migratedCarolInId = restoredCarol.getIncomingMessageId();
				migratedCarolOutId = restoredCarol.getOutgoingMessageId();
			}
			// Records with neither incoming nor outgoing message id are rejected.
			assertThrows(IllegalArgumentException.class, () -> new MessagingStore.StoredFriendRequest(
					Id.random(), self, "bad", 3000L, 3000L, false, null, 0L, null, null,
					DeliveryStatus.UNDELIVERED, null, 0L));
		} finally {
			await(migratedStore.close());
		}

		if (!empty) {
			DatabaseStore reopened = createMigrationStore(backend, directory, schema, null);
			try {
				assertEquals(3, await(reopened.open(vertx)));
				MessagingRepository reopenedRepo = new MessagingRepository(reopened);
				assertEquals(migratedAliceId, await(reopenedRepo.getFriendRequest(alice)).getMessageId());
				assertEquals(migratedBobId, await(reopenedRepo.getFriendRequest(bob)).getMessageId());
				PhotonFriendRequest reopenedCarol = (PhotonFriendRequest) await(reopenedRepo.getFriendRequest(carol));
				assertEquals(migratedCarolInId, reopenedCarol.getIncomingMessageId());
				assertEquals(migratedCarolOutId, reopenedCarol.getOutgoingMessageId());
			} finally {
				await(reopened.close());
			}
		}
	}

	private DatabaseStore createMigrationStore(String backend, Path directory, String schema, Path scripts) {
		if (backend.equals("postgres")) {
			if (scripts == null)
				return new PostgresDatabase(pgServer.getDatabaseUri(), 1, schema);
			return new PostgresDatabase(pgServer.getDatabaseUri(), 1, schema) {
				@Override
				protected Path getMigrationPath() {
					return scripts;
				}
			};
		}
		String uri = SqliteDatabase.CONNECTION_URI_PREFIX + directory.resolve(schema + ".db");
		if (scripts == null)
			return new SqliteDatabase(uri, 1);
		return new SqliteDatabase(uri, 1) {
			@Override
			protected Path getMigrationPath() {
				return scripts;
			}
		};
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testFriendRequestListAndRemoval(String name, MessagingRepository repo, VertxTestContext context) {
		Id initiatorId = Id.random();
		List<Id> ids = List.of(Id.random(), Id.random(), Id.random(), Id.random());
		List<Future<Void>> puts = new ArrayList<>();
		for (int i = 0; i < ids.size(); i++)
			puts.add(repo.putFriendRequest(new PhotonFriendRequest(ids.get(i), initiatorId, "Hello #" + i, 1000L * (i + 1), 0, Id.random())));

		Future.all(puts)
				.compose(v -> repo.getFriendRequests())
				.compose(list -> {
					// Newest first.
					context.verify(() -> assertEquals(List.of(ids.get(3), ids.get(2), ids.get(1), ids.get(0)),
							list.stream().map(FriendRequest::getUserId).toList()));
					return repo.removeFriendRequest(ids.get(0));
				})
				.compose(removed -> {
					context.verify(() -> assertTrue(removed));
					return repo.removeFriendRequest(ids.get(0));
				})
				.compose(removed -> {
					context.verify(() -> assertFalse(removed));
					return repo.removeFriendRequests(List.of(ids.get(1), Id.random()));
				})
				.compose(removed -> {
					context.verify(() -> assertTrue(removed));
					return repo.removeFriendRequests(List.of(ids.get(1), Id.random()));
				})
				.compose(removed -> {
					context.verify(() -> assertFalse(removed));
					// Nothing asked, nothing removed.
					return repo.removeFriendRequests(List.of());
				})
				.compose(removed -> {
					context.verify(() -> assertFalse(removed));
					return repo.getFriendRequests();
				})
				.compose(list -> {
					context.verify(() -> assertEquals(List.of(ids.get(3), ids.get(2)),
							list.stream().map(FriendRequest::getUserId).toList()));
					return repo.clearFriendRequests();
				})
				.compose(v -> repo.getFriendRequests())
				.onComplete(context.succeeding(list -> {
					context.verify(() -> assertTrue(list.isEmpty()));
					context.completeNow();
				}));
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("databaseProvider")
	@Timeout(value = 10, timeUnit = TimeUnit.SECONDS)
	void testChannelLifecycleScenario(String name, MessagingRepository repo, VertxTestContext context) {
		PhotonChannel channel = randomChannel();
		Channel.Member owner = new ChannelMember(channel.getOwnerId(), Channel.Role.OWNER, System.currentTimeMillis());

		repo.putContactLocally(channel)
				.compose(v -> repo.putChannelMembers(channel.getId(), List.of(owner)))
				.compose(v -> {
					PhotonMessage<MessageContent> msg = randomMessage(channel.getId());
					return repo.putMessage(msg);
				})
				.compose(v -> repo.getConversation(channel.getId()))
				.onComplete(context.succeeding(conv -> {
					context.verify(() -> {
						assertNotNull(conv);
						assertTrue(conv.getContact() instanceof Channel);
						assertEquals(channel.getName(), conv.getContact().getName());
					});
					context.completeNow();
				}));
	}

	// Helpers
	static Friend randomFriend() {
		return new Friend(Id.random(), Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES),
				faker.name().fullName(), faker.name().name(), faker.olympicSport().ancientOlympics(),
				false, false, System.currentTimeMillis(), System.currentTimeMillis(), 1);
	}

	static PhotonChannel randomChannel() {
		return new PhotonChannel(Id.random(), Random.randomBytes(PhotonContact.ENCRYPTED_SESSION_KEY_BYTES),
				Id.random(), Channel.Permission.PUBLIC,
				faker.company().name(), faker.lorem().sentence(),
				false, System.currentTimeMillis(), System.currentTimeMillis());
	}

	static Channel.Member randomMember() {
		return new ChannelMember(Id.random(), Channel.Role.MEMBER, System.currentTimeMillis());
	}

	static PhotonMessage<MessageContent> randomMessage(Id conversationId) {
		Id mid = Id.random();
		long now = System.currentTimeMillis();
		MessageContent content = MessageContent.text(Map.of(), faker.lorem().paragraph());
		PhotonMessage<MessageContent> msg = new PhotonMessage<>(mid, Id.random(), Message.Type.CONTENT_MESSAGE, now, content);
		msg.setConversationId(conversationId);
		return msg;
	}
}
