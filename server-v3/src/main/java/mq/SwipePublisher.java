package mq;

import com.google.gson.Gson;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.MessageProperties;
import model.SwipeEventMessage;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeoutException;

/**
 * borrow channel -> publish (persistent) -> wait for broker confirm -> return channel.
 * Shared by all Tomcat request threads; thread safety comes from the pool.
 */
public class SwipePublisher {

  private final ChannelPool channelPool;
  private final Gson gson = new Gson();
  private final String serverId;

  public SwipePublisher(ChannelPool channelPool, String serverId) {
    this.channelPool = channelPool;
    this.serverId = serverId;
  }


  /** Returns normally only if the broker confirmed the message. Otherwise throws. */
  public void publish(SwipeEventMessage event) throws IOException, InterruptedException {
    byte[] body = gson.toJson(event).getBytes(StandardCharsets.UTF_8);
    Channel channel = channelPool.borrowChannel();
    try {
      channel.basicPublish(
          RabbitTopology.EXCHANGE_NAME,
          RabbitTopology.routingKeyFor(event.getResortID()),
          MessageProperties.PERSISTENT_TEXT_PLAIN,   // written to disk, survives a broker restart
          body);
      // Throws on nack (e.g. queue full), on timeout, or if the channel dies.
      channel.waitForConfirmsOrDie(channelPool.getConfig().getConfirmTimeoutMs());
    } catch (TimeoutException e) {
      throw new IOException("No broker confirm for event " + event.getEventId(), e);
    } finally {
      channelPool.returnChannel(channel);   // always, success or failure
    }
  }

  public String getServerId() {
    return serverId;
  }

  /** SERVER_ID env var if set (e.g. ingest-1), otherwise the hostname. */
  public static String resolveServerId() {
    String configured = System.getProperty("SERVER_ID");
    if (configured == null || configured.isEmpty()) {
      configured = System.getenv("SERVER_ID");
    }
    if (configured != null && !configured.isEmpty()) {
      return configured;
    }
    try {
      return InetAddress.getLocalHost().getHostName();
    } catch (Exception e) {
      return "ingest-unknown";
    }
  }
}
