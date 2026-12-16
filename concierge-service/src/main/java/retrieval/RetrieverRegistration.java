package retrieval;

import agent.ResortInfoRetriever;

import java.util.logging.Level;
import java.util.logging.Logger;
import javax.servlet.ServletContext;
import javax.servlet.ServletContextEvent;
import javax.servlet.ServletContextListener;
import javax.servlet.annotation.WebListener;

/**
 * Registers the resort-info retriever when the concierge web app starts.
 *
 * Tomcat calls every listener's contextInitialized() before it initializes any servlet,
 * so JobStatusAPI.init() finds the retriever under ResortInfoRetriever.CONTEXT_ATTRIBUTE.
 */
@WebListener
public class RetrieverRegistration implements ServletContextListener {
    private static final Logger LOG = Logger.getLogger(RetrieverRegistration.class.getName());

    @Override
    public void contextInitialized(ServletContextEvent event) {
        ServletContext context = event.getServletContext();
        try {
            KeywordResortInfoRetriever retriever = new KeywordResortInfoRetriever();
            context.setAttribute(ResortInfoRetriever.CONTEXT_ATTRIBUTE, retriever);
            LOG.info("Resort info retriever registered with " + retriever.size() + " corpus entries");
        } catch (RuntimeException e) {
            // A broken corpus should not take the concierge down: without a retriever the
            // agent still answers, it just says resort information is unavailable.
            LOG.log(Level.SEVERE, "Resort info retriever disabled: the corpus could not be loaded", e);
        }
    }

    @Override
    public void contextDestroyed(ServletContextEvent event) {
        event.getServletContext().removeAttribute(ResortInfoRetriever.CONTEXT_ATTRIBUTE);
    }
}