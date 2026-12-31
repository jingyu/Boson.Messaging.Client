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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import io.bosonnetwork.Id;
import io.bosonnetwork.photonmessaging.DeliveryStatus;

public class PhotonFriendRequestTests {
	private static final long WEEK = TimeUnit.DAYS.toMillis(7);

	@Test
	void newRequestIsPending() {
		Id userId = Id.random();
		Id initiatorId = Id.random();
		Id messageId = Id.random();

		long before = System.currentTimeMillis();
		PhotonFriendRequest fr = new PhotonFriendRequest(userId, initiatorId, "Hello", messageId);
		long after = System.currentTimeMillis();

		assertEquals(userId, fr.getUserId());
		assertEquals(initiatorId, fr.getInitiatorId());
		assertEquals("Hello", fr.getHello());
		assertNull(fr.getIncomingMessageId());
		assertEquals(messageId, fr.getOutgoingMessageId());
		assertEquals(messageId, fr.getMessageId());
		assertEquals(DeliveryStatus.UNDELIVERED, fr.getDeliveryStatus());
		assertNull(fr.getDeliveryReason());
		assertEquals(0, fr.getDeliveryAt());
		assertFalse(fr.isAccepted());
		assertNull(fr.getAcceptedBy());
		assertFalse(fr.isExpired());
		assertEquals(0, fr.getAcceptedAt());
		assertThat(fr.getCreatedAt()).isBetween(before, after);
		// Never updated yet: the update time starts at the creation time.
		assertEquals(fr.getCreatedAt(), fr.getUpdatedAt());
	}

	@Test
	void helloIsOptional() {
		PhotonFriendRequest fr = new PhotonFriendRequest(Id.random(), Id.random(), null, Id.random());
		assertNull(fr.getHello());
	}

	@Test
	void zeroUpdateTimeFallsBackToCreationTime() {
		PhotonFriendRequest fr = new PhotonFriendRequest(Id.random(), Id.random(), "Hello", 1000, 0, Id.random());
		assertEquals(1000, fr.getCreatedAt());
		assertEquals(1000, fr.getUpdatedAt());

		PhotonFriendRequest updated = new PhotonFriendRequest(Id.random(), Id.random(), "Hello", 1000, 2000, Id.random());
		assertEquals(1000, updated.getCreatedAt());
		assertEquals(2000, updated.getUpdatedAt());
	}

	@Test
	void restoredStateIsKept() {
		Id peer = Id.random();
		Id self = Id.random();
		Id incomingId = Id.random();
		Id outgoingId = Id.random();
		PhotonFriendRequest fr = new PhotonFriendRequest(peer, peer, "Hello",
				1000, 3000, true, self, 3000, incomingId, outgoingId, DeliveryStatus.DELIVERED, "ok", 4000);
		assertTrue(fr.isAccepted());
		assertEquals(self, fr.getAcceptedBy());
		assertEquals(1000, fr.getCreatedAt());
		assertEquals(3000, fr.getUpdatedAt());
		assertEquals(3000, fr.getAcceptedAt());
		assertEquals(incomingId, fr.getIncomingMessageId());
		assertEquals(outgoingId, fr.getOutgoingMessageId());
		assertEquals(outgoingId, fr.getMessageId());
		assertEquals(DeliveryStatus.DELIVERED, fr.getDeliveryStatus());
		assertEquals("ok", fr.getDeliveryReason());
		assertEquals(4000, fr.getDeliveryAt());
	}

	@Test
	void acceptMarksNow() {
		Id peer = Id.random();
		Id self = Id.random();
		long created = System.currentTimeMillis() - 60_000;
		PhotonFriendRequest fr = new PhotonFriendRequest(peer, self, "Hello", created, created, Id.random());

		long before = System.currentTimeMillis();
		fr.accept(peer);
		long after = System.currentTimeMillis();

		assertTrue(fr.isAccepted());
		assertEquals(peer, fr.getAcceptedBy());
		assertThat(fr.getAcceptedAt()).isBetween(before, after);
		assertEquals(fr.getAcceptedAt(), fr.getUpdatedAt());
		assertEquals(created, fr.getCreatedAt());
	}

	@Test
	void acceptAtTakesTheGivenTime() {
		Id peer = Id.random();
		Id self = Id.random();
		Id originalMessageId = Id.random();
		PhotonFriendRequest fr = new PhotonFriendRequest(peer, self, "Hello", 1000, 1000,
				false, null, 0, null, originalMessageId, DeliveryStatus.DELIVERED, null, 1500);
		fr.accept(peer, 5000);

		assertTrue(fr.isAccepted());
		assertEquals(peer, fr.getAcceptedBy());
		assertEquals(5000, fr.getAcceptedAt());
		assertEquals(5000, fr.getUpdatedAt());
		assertEquals(1000, fr.getCreatedAt());
		assertNull(fr.getIncomingMessageId());
		assertEquals(originalMessageId, fr.getOutgoingMessageId());
		assertEquals(originalMessageId, fr.getMessageId());
		assertEquals(DeliveryStatus.DELIVERED, fr.getDeliveryStatus());
		assertEquals(1500, fr.getDeliveryAt());
	}

	@Test
	void acceptWithMessageIdSetsOutgoingAcceptIdWhilePreservingIncomingId() {
		Id peer = Id.random();
		Id self = Id.random();
		Id incomingMessageId = Id.random();
		Id acceptMessageId = Id.random();
		PhotonFriendRequest fr = new PhotonFriendRequest(peer, peer, "Hello", 1000, 1000,
				false, null, 0, incomingMessageId, null, DeliveryStatus.DELIVERED, "previous", 1500);
		fr.accept(self, 5000, acceptMessageId);

		assertTrue(fr.isAccepted());
		assertEquals(self, fr.getAcceptedBy());
		assertEquals(5000, fr.getAcceptedAt());
		assertEquals(5000, fr.getUpdatedAt());
		assertEquals(incomingMessageId, fr.getIncomingMessageId());
		assertEquals(acceptMessageId, fr.getOutgoingMessageId());
		assertEquals(acceptMessageId, fr.getMessageId());
		assertEquals(DeliveryStatus.UNDELIVERED, fr.getDeliveryStatus());
		assertNull(fr.getDeliveryReason());
		assertEquals(0, fr.getDeliveryAt());
	}

	@Test
	void pendingRequestExpiresAfterAWeek() {
		long now = System.currentTimeMillis();

		PhotonFriendRequest fresh = new PhotonFriendRequest(Id.random(), Id.random(), "Hello",
				now - WEEK + 60_000, now - WEEK + 60_000, Id.random());
		assertFalse(fresh.isExpired());

		PhotonFriendRequest stale = new PhotonFriendRequest(Id.random(), Id.random(), "Hello",
				now - WEEK - 60_000, now - WEEK - 60_000, Id.random());
		assertTrue(stale.isExpired());
	}

	@Test
	void expiryCountsFromTheSendTimeNotTheArrival() {
		long now = System.currentTimeMillis();

		// Sent eight days ago, received a minute ago (the recipient was offline): expired, as it is
		// on the sender's side, so both sides agree.
		PhotonFriendRequest late = new PhotonFriendRequest(Id.random(), Id.random(), "Hello",
				now - WEEK - TimeUnit.DAYS.toMillis(1), now - 60_000, Id.random());
		assertTrue(late.isExpired());

		// Sent a day ago, whenever it arrived: still pending.
		PhotonFriendRequest recent = new PhotonFriendRequest(Id.random(), Id.random(), "Hello",
				now - TimeUnit.DAYS.toMillis(1), now, Id.random());
		assertFalse(recent.isExpired());
	}

	@Test
	void acceptedRequestNeverExpires() {
		Id peer = Id.random();
		Id self = Id.random();
		long longAgo = System.currentTimeMillis() - 4 * WEEK;
		PhotonFriendRequest fr = new PhotonFriendRequest(peer, self, "Hello",
				longAgo, longAgo, true, peer, longAgo, null, Id.random(), DeliveryStatus.UNDELIVERED, null, 0);
		assertFalse(fr.isExpired());

		PhotonFriendRequest acceptedLate = new PhotonFriendRequest(peer, self, "Hello",
				longAgo, longAgo, Id.random());
		assertTrue(acceptedLate.isExpired());
		acceptedLate.accept(peer, longAgo + 1);
		assertFalse(acceptedLate.isExpired());
	}

	@Test
	void directionFollowsTheInitiator() {
		Id other = Id.random();
		Id self = Id.random();

		// The record's user is always the other side; the initiator says who sent it.
		PhotonFriendRequest outgoing = new PhotonFriendRequest(other, self, "Hello", Id.random());
		assertTrue(outgoing.isOutgoing());
		assertNull(outgoing.getIncomingMessageId());
		assertEquals(outgoing.getMessageId(), outgoing.getOutgoingMessageId());

		PhotonFriendRequest incoming = new PhotonFriendRequest(other, other, "Hello", Id.random());
		assertFalse(incoming.isOutgoing());
		assertEquals(incoming.getMessageId(), incoming.getIncomingMessageId());
		assertNull(incoming.getOutgoingMessageId());

		// Accepting does not change the direction.
		outgoing.accept(other);
		incoming.accept(self, System.currentTimeMillis(), Id.random());
		assertTrue(outgoing.isOutgoing());
		assertFalse(incoming.isOutgoing());
		assertEquals(other, outgoing.getAcceptedBy());
		assertEquals(self, incoming.getAcceptedBy());
	}

	@Test
	void expiryAtAGivenTime() {
		Id peer = Id.random();
		Id self = Id.random();
		PhotonFriendRequest fr = new PhotonFriendRequest(peer, self, "Hello", 1000, 1000, Id.random());
		assertFalse(fr.isExpiredAt(1000));
		assertFalse(fr.isExpiredAt(1000 + WEEK - 1));
		assertTrue(fr.isExpiredAt(1000 + WEEK));

		fr.accept(peer, 2000);
		assertFalse(fr.isExpiredAt(1000 + 2 * WEEK));
	}

	@Test
	void receivedRequestKeepsTheSendersTimeWhenNotInTheFuture() {
		Id sender = Id.random();
		Id pastMessageId = Id.random();
		Id exactMessageId = Id.random();
		long now = 1_000_000;

		// Created when sent, updated when received.
		PhotonFriendRequest past = PhotonFriendRequest.received(sender, sender, "Hello", now - 5000, now, pastMessageId);
		assertEquals(now - 5000, past.getCreatedAt());
		assertEquals(now, past.getUpdatedAt());
		assertEquals(pastMessageId, past.getMessageId());
		assertEquals(DeliveryStatus.UNDELIVERED, past.getDeliveryStatus());
		assertEquals(0, past.getDeliveryAt());
		assertFalse(past.isOutgoing());
		assertFalse(past.isAccepted());

		PhotonFriendRequest exact = PhotonFriendRequest.received(sender, sender, "Hello", now, now, exactMessageId);
		assertEquals(now, exact.getCreatedAt());
		assertEquals(now, exact.getUpdatedAt());
		assertEquals(exactMessageId, exact.getMessageId());
	}

	@Test
	void receivedRequestDatedInTheFutureStartsNow() {
		Id sender = Id.random();
		long now = 1_000_000;

		// A sender clock a year ahead must not push the expiry out by a year.
		PhotonFriendRequest future = PhotonFriendRequest.received(sender, sender, "Hello",
				now + TimeUnit.DAYS.toMillis(365), now, Id.random());
		assertEquals(now, future.getCreatedAt());
		assertEquals(now, future.getUpdatedAt());
		assertFalse(future.isExpiredAt(now + WEEK - 1));
		assertTrue(future.isExpiredAt(now + WEEK));
	}

	@Test
	void notInTheFutureCapsAtNow() {
		assertEquals(10, PhotonFriendRequest.notInTheFuture(10, 20));
		assertEquals(20, PhotonFriendRequest.notInTheFuture(20, 20));
		assertEquals(20, PhotonFriendRequest.notInTheFuture(30, 20));
	}
}
