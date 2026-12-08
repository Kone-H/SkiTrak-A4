package model;

/**
 * The message published to RabbitMQ for one valid swipe.
 * Field names match the A2 Part 1 queue message format exactly
 * (Gson uses the field names as JSON keys).
 */
public class SwipeEventMessage {
  private String eventId;     // UUID, the idempotence key the consumer dedupes on
  private String resortID;
  private String dayID;
  private String skierID;
  private String liftID;
  private int vertical;
  private int time;
  private String timestamp;   // ISO-8601, this server's clock
  private String serverId;    // which ingest instance produced it

  public SwipeEventMessage() {
  }

  public SwipeEventMessage(String eventId, String resortID, String dayID, String skierID,
      String liftID, int vertical, int time, String timestamp, String serverId) {
    this.eventId = eventId;
    this.resortID = resortID;
    this.dayID = dayID;
    this.skierID = skierID;
    this.liftID = liftID;
    this.vertical = vertical;
    this.time = time;
    this.timestamp = timestamp;
    this.serverId = serverId;
  }

  public String getEventId() { return eventId; }
  public String getResortID() { return resortID; }
  public String getDayID() { return dayID; }
  public String getSkierID() { return skierID; }
  public String getLiftID() { return liftID; }
  public int getVertical() { return vertical; }
  public int getTime() { return time; }
  public String getTimestamp() { return timestamp; }
  public String getServerId() { return serverId; }
}