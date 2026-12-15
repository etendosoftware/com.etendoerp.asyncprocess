package com.etendoerp.asyncprocess.util;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.mockito.MockedStatic;
import org.openbravo.dal.core.OBContext;
import org.openbravo.dal.service.OBDal;

/**
 * Unit tests for {@link DalSessionUtil}.
 */
class DalSessionUtilTest {

  private static final String DESCRIPTION = "loading test data";

  private MockedStatic<OBContext> mockedOBContext;
  private MockedStatic<OBDal> mockedOBDal;
  private OBDal mockDal;

  @BeforeEach
  void setUp() {
    mockedOBContext = Mockito.mockStatic(OBContext.class);
    mockedOBDal = Mockito.mockStatic(OBDal.class);
    mockDal = mock(OBDal.class);
    mockedOBDal.when(OBDal::getInstance).thenReturn(mockDal);
  }

  @AfterEach
  void tearDown() {
    mockedOBContext.close();
    mockedOBDal.close();
  }

  @Test
  void testClosesSessionAndRestoresPreviousContext() {
    OBContext previous = mock(OBContext.class);

    DalSessionUtil.closeReadOnlySession(previous, DESCRIPTION);

    verify(mockDal, times(1)).rollbackAndClose();
    mockedOBContext.verify(() -> OBContext.setOBContext(previous), times(1));
  }

  @Test
  void testNullPreviousContextRemovesTheCurrentOne() {
    DalSessionUtil.closeReadOnlySession(null, DESCRIPTION);

    verify(mockDal, times(1)).rollbackAndClose();
    mockedOBContext.verify(() -> OBContext.setOBContext((OBContext) null), times(1));
  }

  @Test
  void testRestoresContextAndDoesNotThrowWhenClosingFails() {
    OBContext previous = mock(OBContext.class);
    doThrow(new IllegalStateException("boom")).when(mockDal).rollbackAndClose();

    assertDoesNotThrow(() -> DalSessionUtil.closeReadOnlySession(previous, DESCRIPTION));

    mockedOBContext.verify(() -> OBContext.setOBContext(previous), times(1));
  }
}
