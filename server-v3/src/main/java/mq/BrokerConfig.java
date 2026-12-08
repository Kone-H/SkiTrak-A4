package mq;

import com.rabbitmq.client.ConnectionFactory;

/**
 * All RabbitMQ settings, read from environment variables
 */
public final class BrokerConfig {

  private final String host;
  private final int port;
  private final String username;
  private final String password;
  private final int channelPoolSize;
  private final long borrowTimeoutMs;
  private final long confirmTimeoutMs;

  private BrokerConfig(String host, int port, String username, String password,
      int channelPoolSize, long borrowTimeoutMs, long confirmTimeoutMs) {
    this.host = host;
    this.port = port;
    this.username = username;
    this.password = password;
    this.channelPoolSize = channelPoolSize;
    this.borrowTimeoutMs = borrowTimeoutMs;
    this.confirmTimeoutMs = confirmTimeoutMs;
  }

  public static BrokerConfig fromEnvironment() {
    return new BrokerConfig(
        get("RABBITMQ_HOST", "localhost"),
        Integer.parseInt(get("RABBITMQ_PORT", "5672")),
        get("RABBITMQ_USER", "guest"),
        get("RABBITMQ_PASS", "guest"),
        Integer.parseInt(get("CHANNEL_POOL_SIZE", "32")),
        Long.parseLong(get("CHANNEL_BORROW_TIMEOUT_MS", "1000")),
        Long.parseLong(get("PUBLISH_CONFIRM_TIMEOUT_MS", "2000")));
  }

  public ConnectionFactory newConnectionFactory() {
    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost(host);
    factory.setPort(port);
    factory.setUsername(username);
    factory.setPassword(password);
    // The assignment asks us to implement reconnection ourselves,
    factory.setAutomaticRecoveryEnabled(false);
    factory.setConnectionTimeout(5_000);
    factory.setRequestedHeartbeat(30);   // detects a dead TCP connection
    return factory;
  }

  public String getHost() { return host; }
  public int getPort() { return port; }
  public int getChannelPoolSize() { return channelPoolSize; }
  public long getBorrowTimeoutMs() { return borrowTimeoutMs; }
  public long getConfirmTimeoutMs() { return confirmTimeoutMs; }

  @Override
  public String toString() {
    // never log the password
    return "BrokerConfig{host=" + host + ", port=" + port + ", user=" + username
        + ", channelPoolSize=" + channelPoolSize + ", borrowTimeoutMs=" + borrowTimeoutMs
        + ", confirmTimeoutMs=" + confirmTimeoutMs + "}";
  }

  private static String get(String name, String defaultValue) {
    String value = System.getProperty(name);
    if (value == null || value.isEmpty()) {
      value = System.getenv(name);
    }
    return (value == null || value.isEmpty()) ? defaultValue : value;
  }
}