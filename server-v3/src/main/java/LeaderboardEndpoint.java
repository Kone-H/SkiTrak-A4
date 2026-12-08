import javax.websocket.OnClose;
import javax.websocket.OnError;
import javax.websocket.OnOpen;
import javax.websocket.Session;
import javax.websocket.server.PathParam;
import javax.websocket.server.ServerEndpoint;

import ws.LeaderboardHub;

/**
 * WS /leaderboard/{resortID} - Assignment 2 version.
 *
 * The A1 synthetic pusher is gone. This endpoint now only registers and
 * unregisters the session in this server's LeaderboardHub; the REAL
 * standings arrive from the consumers through the backplane
 * (mq.BackplaneSubscriber -> LeaderboardHub.onBackplaneUpdate) and are
 * pushed to the sessions registered here.
 *
 * Push message (what the A1 client parses: it only reads serverTimestamp):
 * {
 *   "resortID": "7", "dayID": "1",
 *   "top": [ {"rank":1, "skierID":"123", "vertical":4200}, ... ],
 *   "swipesAggregated": 50123,          // swipes applied for this resort/day so far
 *   "lastSwipeTimestamp": "ISO-8601",   // ingest-server time of the newest applied swipe
 *   "computedAt": "ISO-8601",           // consumer time when this snapshot was built
 *   "serverTimestamp": "ISO-8601"       // this server's time when it received it
 * }
 */
@ServerEndpoint("/leaderboard/{resortID}")
public class LeaderboardEndpoint {

  @OnOpen
  public void onOpen(Session session, @PathParam("resortID") String resortID) {
    LeaderboardHub.register(resortID, session);
  }

  @OnClose
  public void onClose(Session session, @PathParam("resortID") String resortID) {
    LeaderboardHub.unregister(resortID, session);
  }

  @OnError
  public void onError(Session session, Throwable t) {
    System.err.println("WebSocket error on " + session.getId() + " - " + t.getMessage());
    LeaderboardHub.unregister(session.getPathParameters().get("resortID"), session);
  }
}
