package skitrak.consumer;

/**
 * The queue message published to RabbitMQ for one valid swipe.
 *
 * Field names and types are exactly the format required by Assignment 2,
 * Part 1 (Gson serializes the field names as-is):
 *
 * <pre>
 * {
 *   "eventId":   "UUID",
 *   "resortID":  "string",
 *   "dayID":     "string",
 *   "skierID":   "string",
 *   "liftID":    "string",
 *   "vertical":  200,
 *   "time":      217,
 *   "timestamp": "ISO-8601",
 *   "serverId":  "string"
 * }
 * </pre>
 *
 * eventId is the idempotence key: consumers dedupe on it, so a swipe that
 * RabbitMQ redelivers (at-least-once) is not counted twice. serverId says
 * which ingest instance produced the event - with several instances behind
 * the load balancer this is what lets monitoring attribute load per server.
 */
public class SwipeEventMessage {
  private String eventId;
  private String resortID;
  private String dayID;
  private String skierID;
  private String liftID;
  private int vertical;
  private int time;
  private String timestamp;
  private String serverId;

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
  public void setEventId(String eventId) { this.eventId = eventId; }

  public String getResortID() { return resortID; }
  public void setResortID(String resortID) { this.resortID = resortID; }

  public String getDayID() { return dayID; }
  public void setDayID(String dayID) { this.dayID = dayID; }

  public String getSkierID() { return skierID; }
  public void setSkierID(String skierID) { this.skierID = skierID; }

  public String getLiftID() { return liftID; }
  public void setLiftID(String liftID) { this.liftID = liftID; }

  public int getVertical() { return vertical; }
  public void setVertical(int vertical) { this.vertical = vertical; }

  public int getTime() { return time; }
  public void setTime(int time) { this.time = time; }

  public String getTimestamp() { return timestamp; }
  public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

  public String getServerId() { return serverId; }
  public void setServerId(String serverId) { this.serverId = serverId; }

  @Override
  public String toString() {
    return "SwipeEventMessage{eventId=" + eventId + ", resortID=" + resortID
        + ", dayID=" + dayID + ", skierID=" + skierID + ", liftID=" + liftID
        + ", vertical=" + vertical + ", time=" + time + ", timestamp=" + timestamp
        + ", serverId=" + serverId + "}";
  }
}
