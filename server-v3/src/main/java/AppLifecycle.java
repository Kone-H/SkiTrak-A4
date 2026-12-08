import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import mq.BackplaneSubscriber;
import mq.BrokerConfig;
import mq.ChannelPool;
import mq.SwipePublisher;

import javax.servlet.ServletContext;
import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import java.util.logging.Logger;



/**
 * Owns the long-lived RabbitMQ objects of this web app.
 *
 * contextInitialized runs once at deploy time, before any request.
 * The objects are stored in the ServletContext, the one place that
 * SkierServlet, HealthServlet and the WebSocket side can all reach.
 * contextDestroyed runs at undeploy / Tomcat shutdown: graceful close.
 *
 * Two separate broker connections (a bulkhead, Week 8):
 *   - ChannelPool: publishes swipes (Part 1)
 *   - BackplaneSubscriber: receives leaderboard updates from the
 *     consumers through leaderboard.fanout (Part 2)
 * A burst of publishes cannot delay leaderboard deliveries, and vice versa.
 */
public class AppLifecycle implements ServletContextListener {

  public static final String ATTR_CHANNEL_POOL = "skitrak.channelPool";
  public static final String ATTR_PUBLISHER = "skitrak.publisher";
  public static final String ATTR_BACKPLANE = "skitrak.backplane";
  public static final String ATTR_DATASOURCE = "skitrak.dataSource";

  private static final Logger logger = Logger.getLogger(AppLifecycle.class.getName());

  @Override
  public void contextInitialized(ServletContextEvent event) {
    BrokerConfig config = BrokerConfig.fromEnvironment();
    String serverId = SwipePublisher.resolveServerId();
    logger.info("Starting server-v2 " + serverId + " with " + config);

    // Neither start() throws if the broker is down: the WAR still deploys,
    // /health answers, and both reconnect in the background.
    ChannelPool pool = new ChannelPool(config, serverId);
    pool.init();
    SwipePublisher publisher = new SwipePublisher(pool, serverId);
    BackplaneSubscriber backplane = new BackplaneSubscriber(config, serverId);
    backplane.start();

    ServletContext context = event.getServletContext();
    context.setAttribute(ATTR_CHANNEL_POOL, pool);
    context.setAttribute(ATTR_PUBLISHER, publisher);
    context.setAttribute(ATTR_BACKPLANE, backplane);

    // DB
    // DB: PostgreSQL connection pool for the stats API
    HikariConfig dbConfig = new HikariConfig();
    dbConfig.setJdbcUrl(env("DB_URL", "jdbc:postgresql://localhost:5432/skitrak"));
    dbConfig.setDriverClassName("org.postgresql.Driver");
    dbConfig.setUsername(env("DB_USER", System.getProperty("user.name")));
    dbConfig.setPassword(env("DB_PASSWORD", ""));
    dbConfig.setMaximumPoolSize(10);
    dbConfig.setConnectionTimeout(2000);        // wait at most 2 s for a connection, then SQLException -> 503
    dbConfig.setInitializationFailTimeout(-1);  // DB down at startup: still deploy, connect on first use
    HikariDataSource dataSource = new HikariDataSource(dbConfig);
    context.setAttribute(ATTR_DATASOURCE, dataSource);
    logger.info("DB pool created for " + dbConfig.getJdbcUrl());

  }



  @Override
  public void contextDestroyed(ServletContextEvent event) {
    ServletContext context = event.getServletContext();
    BackplaneSubscriber backplane = (BackplaneSubscriber) context.getAttribute(ATTR_BACKPLANE);
    if (backplane != null) {
      backplane.close();
    }
    ChannelPool pool = (ChannelPool) context.getAttribute(ATTR_CHANNEL_POOL);
    if (pool != null) {
      pool.close();
    }
    HikariDataSource dataSource = (HikariDataSource) context.getAttribute(ATTR_DATASOURCE);
    if (dataSource != null) {
      dataSource.close();
    }
    logger.info("server-v3 stopped, RabbitMQ connections and DB pool closed");
  }

  private static String env(String key, String fallback) {
    String value = System.getenv(key);
    return (value == null || value.isEmpty()) ? fallback : value;
  }
}

