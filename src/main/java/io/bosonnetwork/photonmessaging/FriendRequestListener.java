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

package io.bosonnetwork.photonmessaging;

import io.bosonnetwork.Id;

/**
 * Listener for events related to friend requests, such as incoming requests, acceptances, and
 * handshake delivery receipts.
 * <p>
 * Local persistence is attempted before dispatch where applicable, but a storage failure does not
 * suppress an observed event. A callback does not guarantee that the update was saved locally.
 */
public interface FriendRequestListener {
	/**
	 * Called when a new friend request incoming.
	 *
	 * @param userId An identifier representing the user sending the friend request.
	 * @param hello A message going with the friend request, possibly a greeting or introduction.
	 */
	void onFriendRequest(Id userId, String hello);

	/**
	 * Called when a friend request has been accepted.
	 *
	 * @param userId An identifier representing the user who accepted the friend request.
	 */
	void onFriendRequestAccepted(Id userId);

	/**
	 * Called when a delivery receipt is received for an outgoing friend request or friend request
	 * acceptance handshake.
	 *
	 * @param userId the identifier of the other user associated with the friend request.
	 * @param receipt the delivery receipt containing the handshake message ID and delivery status.
	 */
	void onFriendRequestDeliveryReceipt(Id userId, MessageDeliveryReceipt receipt);
}