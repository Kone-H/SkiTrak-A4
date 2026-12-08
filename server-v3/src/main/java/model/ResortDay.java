package model;

// helper data schema for SkierStats Class
public class ResortDay {

  private final int resortID;
  private final int dayID;
  private final int runs;
  private final int vertical;
  private final int favoriteLift;


  public ResortDay(int resortID, int dayID, int runs, int vertical, int favoriteLift) {
    this.resortID = resortID;
    this.dayID = dayID;
    this.runs = runs;
    this.vertical = vertical;
    this.favoriteLift = favoriteLift;
  }

  public int getRuns() {
    return runs;
  }
  public int getVertical() {
    return vertical;
  }
}
