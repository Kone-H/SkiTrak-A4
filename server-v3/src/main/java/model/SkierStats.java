package model;

import java.util.ArrayList;
import java.util.List;

// data schema designed for GetStats
public class SkierStats {
  private final int skierId;
  private int totalRuns;
  private  int totalVertical;
  private final List<ResortDay> perResortDay = new ArrayList<>();

  public SkierStats(int skierId) {
    this.skierId = skierId;
  }

  public void calculateResortDays( ResortDay resortDay ) {
    perResortDay.add(resortDay);
    totalVertical += resortDay.getVertical();
    totalRuns += resortDay.getRuns();
  }

  public boolean isEmpty() {
    return perResortDay.isEmpty();
  }
}
