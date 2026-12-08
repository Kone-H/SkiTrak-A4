import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import javax.websocket.ClientEndpoint;
import javax.websocket.OnClose;
import javax.websocket.OnError;
import javax.websocket.OnMessage;
import javax.websocket.Session;
import javax.websocket.WebSocketContainer;
import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

// FromLab 2 Part 6 EchoClient: @ClientEndpoint + @OnMessage,
@ClientEndpoint
public class LeaderboardSubscriber {

  // A2: resortID -> last leaderboard message received (shared by all subscribers)
  private static final Map<String, JsonObject> lastByResort = new ConcurrentHashMap<>();

  private final AtomicInteger updatesReceived;   // leaderboard messages received by this subscriber
  private final Queue<Long> pushLatencies;       // receive time - serverTimestamp, in ms
  private final AtomicInteger reconnections;
  private final AtomicBoolean ingestDone;        // set by main when all swipes are sent
  private final WebSocketContainer container;
  private final URI uri;

  public LeaderboardSubscriber(AtomicInteger updatesReceived, Queue<Long> pushLatencies,
      AtomicInteger reconnections, AtomicBoolean ingestDone,
      WebSocketContainer container, URI uri) {
    this.updatesReceived = updatesReceived;
    this.pushLatencies = pushLatencies;
    this.reconnections = reconnections;
    this.ingestDone = ingestDone;
    this.container = container;
    this.uri = uri;
  }

  @OnMessage
  public void onMessage(String message) {
    long receiveTime = System.currentTimeMillis();   // take the time before parsing
    JsonObject json = JsonParser.parseString(message).getAsJsonObject();
    String serverTimestamp = json.get("serverTimestamp").getAsString();
    if (json.has("resortID")) {
      lastByResort.put(json.get("resortID").getAsString(), json);
    }
    pushLatencies.add(receiveTime - Instant.parse(serverTimestamp).toEpochMilli());
    updatesReceived.incrementAndGet();   // one leaderboard received
  }

  /** One line: resort, swipes aggregated and the top 3 of the last leaderboard received. */
  public static String lastSummary(String resortID) {
    JsonObject json = lastByResort.get(resortID);
    if (json == null) {
      return "resort " + resortID + ": no leaderboard received";
    }
    StringBuilder line = new StringBuilder("resort " + resortID);
    if (json.has("swipesAggregated")) {
      line.append(" (").append(json.get("swipesAggregated").getAsLong()).append(" swipes aggregated)");
    }
    line.append(":");
    JsonArray top = json.getAsJsonArray("top");
    for (int i = 0; i < Math.min(3, top.size()); i++) {
      JsonObject row = top.get(i).getAsJsonObject();
      JsonElement skier = row.get("skierID");
      line.append(" #").append(row.get("rank").getAsInt()).append(" skier ")
          .append(skier.getAsString()).append("=").append(row.get("vertical").getAsLong()).append("ft");
    }
    return line.toString();
  }

  @OnClose
  public void onClose(Session session) {
    if (!ingestDone.get()) {
      new Thread(this::reconnect).start();   // reconnect off the WebSocket callback thread
    }
  }

  @OnError
  public void onError(Session session, Throwable t) {
    System.out.println("Error on " + session.getId() + ": " + t.getMessage());
  }

  private void reconnect() {
    for (int attempt = 1; attempt <= 5 && !ingestDone.get(); attempt++) {
      try {
        Thread.sleep(1000L * attempt);
        container.connectToServer(this, uri);
        reconnections.incrementAndGet();
        return;
      } catch (Exception e) {
        // server not reachable yet: try again
      }
    }
  }
}