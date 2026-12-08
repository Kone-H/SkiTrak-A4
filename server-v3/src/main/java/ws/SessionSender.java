package ws;

import javax.websocket.SendHandler;
import javax.websocket.SendResult;
import javax.websocket.Session;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;

/**
 * Pushes leaderboard JSON to ONE WebSocket session, never blocking the
 * caller and never starting a second send while one is in flight.
 *
 * Why this exists: Tomcat throws IllegalStateException ("remote endpoint
 * was in state [TEXT_FULL_WRITING]") if getAsyncRemote().sendText() is
 * called while the previous async send on the same session is unfinished.
 * Under load (many updates per second) that happens constantly. Blocking
 * sends (getBasicRemote) would instead let one slow client stall the
 * backplane thread for every other client.
 *
 * Policy, "latest wins": at most one send in flight plus one pending
 * message. A newer leaderboard replaces an unsent older one - an old
 * snapshot is worthless once a newer one exists, so this is coalescing,
 * not data loss.
 */
final class SessionSender implements SendHandler {

  private static final Logger logger = Logger.getLogger(SessionSender.class.getName());
  private static final AtomicLong coalesced = new AtomicLong();

  private final Session session;
  private final AtomicReference<String> pending = new AtomicReference<>();
  private final AtomicBoolean sending = new AtomicBoolean(false);

  SessionSender(Session session) {
    this.session = session;
  }

  static long coalescedTotal() {
    return coalesced.get();
  }

  void offer(String json) {
    if (pending.getAndSet(json) != null) {
      coalesced.incrementAndGet();   // an unsent older snapshot was replaced
    }
    trySend();
  }

  private void trySend() {
    while (true) {
      if (!sending.compareAndSet(false, true)) {
        return;   // a send is in flight; onResult() will pick up the pending message
      }
      String next = pending.getAndSet(null);
      if (next == null) {
        sending.set(false);
        // Re-check: offer() may have set pending between getAndSet and set(false).
        if (pending.get() == null) {
          return;
        }
        continue;
      }
      if (!session.isOpen()) {
        sending.set(false);
        return;
      }
      try {
        session.getAsyncRemote().sendText(next, this);
        return;
      } catch (RuntimeException e) {
        sending.set(false);
        logger.fine("Push to session " + session.getId() + " failed: " + e.getMessage());
        return;
      }
    }
  }

  @Override
  public void onResult(SendResult result) {
    if (!result.isOK() && result.getException() != null) {
      logger.fine("Push to session " + session.getId() + " failed: "
          + result.getException().getMessage());
    }
    sending.set(false);
    trySend();
  }
}
