import com.google.gson.Gson;
import mq.BackplaneSubscriber;
import mq.ChannelPool;
import mq.SwipePublisher;
import ws.LeaderboardHub;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * GET /health - ALB target-group health check (30s / 5s / 2 / 3).
 *
 * Readiness check: "can THIS instance accept swipes right now?"
 *   200  the publish connection to RabbitMQ is up
 *   503  not initialized, or the connection to RabbitMQ is down
 *        (the background thread is reconnecting)
 *
 * If only one instance cannot reach the broker (bad RABBITMQ_HOST,
 * security group), the ALB stops routing to it and it shows as
 * unhealthy in the target group. If the shared broker itself is down,
 * every target is unhealthy and the ALB fails open - no worse than 200.
 *
 * The body adds details for humans and the monitoring scripts.
 * Cheap and non-blocking: reads in-memory state only, never talks to
 * the broker, so it always answers well inside the 5 s timeout.
 */
public class HealthServlet extends HttpServlet {
  private final Gson gson = new Gson();

  @Override
  protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
    ChannelPool pool = (ChannelPool) getServletContext().getAttribute(AppLifecycle.ATTR_CHANNEL_POOL);
    SwipePublisher publisher =
        (SwipePublisher) getServletContext().getAttribute(AppLifecycle.ATTR_PUBLISHER);
    BackplaneSubscriber backplane =
        (BackplaneSubscriber) getServletContext().getAttribute(AppLifecycle.ATTR_BACKPLANE);

    boolean ready = pool != null && pool.isConnected();

    // map instead of string: easier to parse by /monitor script
    // simpler than writing a bunch of '\'
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("status", ready ? "Active" : "Degraded");
    body.put("serverId", publisher == null ? null : publisher.getServerId());
    body.put("brokerConnected", ready);
    body.put("availableChannels", pool == null ? 0 : pool.availableChannels());
    body.put("backplaneConnected", backplane != null && backplane.isConnected());
    body.put("backplaneUpdatesReceived", LeaderboardHub.getUpdatesReceived());
    body.put("wsSubscribers", LeaderboardHub.subscriberCount());

    // an http consisted of 3 part:
    // body(above)  type(57) status(58)
    res.setContentType("application/json");
    res.setStatus(ready ? HttpServletResponse.SC_OK : HttpServletResponse.SC_SERVICE_UNAVAILABLE);
    // gson translate between json(a text message) and java object
    res.getWriter().write(gson.toJson(body));
  }
}
