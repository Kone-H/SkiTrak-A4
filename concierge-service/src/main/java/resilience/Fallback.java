package resilience;
/*Fallback: provide a default answer when the request fails--timeout, 5XX error, Circuit OPEN*/
/* get stats summary of this skier for this request */
public class Fallback {
    public String FallbackAnswer(String statsSummary){
        return "Personalized recommendations are temporarily unavailable." + "\n" +
        "Here are your skiing stats for today:\n" + statsSummary;
    }  
}
