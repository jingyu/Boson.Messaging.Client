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

import java.util.concurrent.CopyOnWriteArrayList;

import org.slf4j.Logger;

import io.bosonnetwork.photonmessaging.ConnectionListener;
import io.bosonnetwork.photonmessaging.exceptions.ConnectionException;

public class ConnectionListenerArray extends CopyOnWriteArrayList<ConnectionListener> implements ConnectionListener {
	private static final long serialVersionUID = -7838487839783662456L;
	private final Logger log;

	public ConnectionListenerArray(ConnectionListener listener, Logger log) {
		super();
		this.log = log;
		add(listener);
	}

	@Override
	public void onConnecting() {
		for (ConnectionListener listener : this) {
			try {
				listener.onConnecting();
			} catch (Throwable t) {
				log.error("Error dispatching onConnecting to listener: {}", listener, t);
			}
		}
	}

	@Override
	public void onConnected() {
		for (ConnectionListener listener : this) {
			try {
				listener.onConnected();
			} catch (Throwable t) {
				log.error("Error dispatching onConnected to listener: {}", listener, t);
			}
		}
	}

	@Override
	public void onContactSynced() {
		for (ConnectionListener listener : this) {
			try {
				listener.onContactSynced();
			} catch (Throwable t) {
				log.error("Error dispatching onReady to listener: {}", listener, t);
			}
		}
	}

	@Override
	public void onDisconnected() {
		for (ConnectionListener listener : this) {
			try {
				listener.onDisconnected();
			} catch (Throwable t) {
				log.error("Error dispatching onDisconnected to listener: {}", listener, t);
			}
		}
	}

	@Override
	public void onConnectionFailed(ConnectionException cause) {
		for (ConnectionListener listener : this) {
			try {
				listener.onConnectionFailed(cause);
			} catch (Throwable t) {
				log.error("Error dispatching onConnectionFailed to listener: {}", listener, t);
			}
		}
	}
}