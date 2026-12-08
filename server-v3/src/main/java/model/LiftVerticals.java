package model;

/**
 * liftID (1-40) -> vertical drop in feet (60-400).
 *
 * The assignment says this table comes from the starter repo, which has not
 * been published. These are fixed stand-in values. They must be identical on
 * every server instance, so they are constants, never random.
 */
public final class LiftVerticals {

  public static final int NUM_LIFTS = 40;

  // Index 0 is unused so that VERTICAL_FT[liftID] works directly.
  private static final int[] VERTICAL_FT = {
      0,
      210, 180, 320,  95, 260, 140, 385, 220,  75, 300,   // lifts  1-10
      165, 240, 355, 120, 290,  60, 195, 330, 150, 275,   // lifts 11-20
      400, 105, 235, 170, 315,  85, 250, 190, 345, 130,   // lifts 21-30
      265, 205, 370, 110, 295, 155, 225, 360,  90, 280    // lifts 31-40
  };

  private LiftVerticals() {
  }

  public static int verticalFor(int liftID) {
    if (liftID < 1 || liftID > NUM_LIFTS) {
      throw new IllegalArgumentException("liftID out of range 1-" + NUM_LIFTS + ": " + liftID);
    }
    return VERTICAL_FT[liftID];
  }
}