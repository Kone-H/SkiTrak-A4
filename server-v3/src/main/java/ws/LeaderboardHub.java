package ws;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import javax.websocket.Session;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The LOCAL subscriber registry of one ingest/WebSocket server.
 *
 * This class only knows the WebSocket sessions connected to THIS server.
 * It never computes a leaderboard: the consumers do that, and the backplane
 * (mq.BackplaneSubscriber) hands every update to onBackplaneUpdate(). That
 * split is the whole connection-locality solution: data is processed
 * anywhere, and each server delivers to the connections it holds.
 *
 * Static because the container creates a new LeaderboardEndpoint object per
 * WebSocket connection, while the registry must be shared by all of them
 * (and by the backplane thread).
 */
public final class LeaderboardHub {

  // resortID -> sessions on THIS server subscribed to that resort
  private static final Map<String, Set<Session>> resortSubscribers = new ConcurrentHashMap<>();
  // session id -> its sender (one in-flight push per session, latest wins)
  private static final Map<String, SessionSender> senders = new ConcurrentHashMap<>();
  // resortID -> last leaderboard JSON, so a new subscriber gets the current
  // standings immediately instead of waiting for the next change
  private static final Map<String, String> latestByResort = new ConcurrentHashMap<>();

  private static final AtomicLong updatesReceived = new AtomicLong();
  private static final AtomicLong pushesQueued = new AtomicLong();

  private LeaderboardHub() {
  }

  public static void register(String resortID, Session session) {
    SessionSender sender = new SessionSender(session);
    senders.put(session.getId(), sender);
    resortSubscribers.computeIfAbsent(resortID, k -> ConcurrentHashMap.newKeySet()).add(session);
    String latest = latestByResort.get(resortID);
    if (latest != null) {
      // Re-stamp: serverTimestamp means "when this server pushed it" (the client's push-latency
      // metric). The snapshot's real age stays visible in its computedAt field.
      JsonObject snapshot = JsonParser.parseString(latest).getAsJsonObject();
      snapshot.addProperty("serverTimestamp", Instant.now().toString());
      sender.offer(snapshot.toString());
    }
  }

  public static void unregister(String resortID, Session session) {
    if (resortID != null) {
      Set<Session> set = resortSubscribers.get(resortID);
      if (set != null) {
        set.remove(session);
      }
    }
    senders.remove(session.getId());
  }

  /**
   * Called by the backplane for EVERY leaderboard update of EVERY resort.
   * Stamps serverTimestamp (the A1 client measures push latency as
   * receive time - serverTimestamp) and pushes to the local subscribers of
   * that resort only. Servers with no subscriber for the resort just cache it.
   */
  public static void onBackplaneUpdate(String json) {
    JsonObject update = JsonParser.parseString(json).getAsJsonObject();
    String resortID = update.get("resortID").getAsString();
    update.addProperty("serverTimestamp", Instant.now().toString());
    String out = update.toString();

    updatesReceived.incrementAndGet();
    latestByResort.put(resortID, out);
    Set<Session> sessions = resortSubscribers.get(resortID);
    if (sessions == null) {
      return;
    }
    for (Session session : sessions) {
      SessionSender sender = senders.get(session.getId());
      if (sender != null) {
        sender.offer(out);
        pushesQueued.incrementAndGet();
      }
    }
  }

  public static int subscriberCount() {
    int total = 0;
    for (Set<Session> set : resortSubscribers.values()) {
      total += set.size();
    }
    return total;
  }

  public static long getUpdatesReceived() {
    return updatesReceived.get();
  }

  public static long getPushesQueued() {
    return pushesQueued.get();
  }

  public static long getPushesCoalesced() {
    return SessionSender.coalescedTotal();
  }
}
