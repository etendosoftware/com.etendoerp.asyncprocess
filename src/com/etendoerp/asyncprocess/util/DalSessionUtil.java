package com.etendoerp.asyncprocess.util;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.openbravo.dal.core.OBContext;
import org.openbravo.dal.service.OBDal;

/**
 * Helper to release the DAL session of threads that run outside of an HTTP request.
 *
 * <p>The {@code DalRequestFilter} only commits/rolls back and closes the DAL session for request
 * threads. Code executed in pooled or scheduled threads that reads data through the DAL must close
 * the session by itself, otherwise the underlying connection remains in the
 * {@code idle in transaction} state, holding a stale snapshot that prevents autovacuum from
 * reclaiming dead rows.</p>
 */
public final class DalSessionUtil {
  private static final Logger log = LogManager.getLogger();

  private DalSessionUtil() {
  }

  /**
   * Rolls back and closes the DAL session of the current thread and restores the given
   * {@link OBContext}. It is meant for read-only paths, where there is nothing to commit.
   *
   * <p>This method never throws: a failure while closing the session is logged and the previous
   * context is restored anyway.</p>
   *
   * @param previousContext
   *     the context that was set in the thread before the read-only work started; {@code null}
   *     removes the current context from the thread
   * @param description
   *     short description of the work that opened the session, used for logging
   */
  public static void closeReadOnlySession(OBContext previousContext, String description) {
    try {
      OBDal.getInstance().rollbackAndClose();
    } catch (Exception e) {
      log.warn("Could not close the DAL session after {}", description, e);
    } finally {
      OBContext.setOBContext(previousContext);
    }
  }
}
