package com.atc.notificationworker.idempotency;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class IdempotencyServiceTest {

    private final ProcessedNotificationRepository repository = mock(ProcessedNotificationRepository.class);
    private final PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
    private final IdempotencyService service = new IdempotencyService(repository, transactionManager);

    @BeforeEach
    void setUp() {
        when(transactionManager.getTransaction(any())).thenReturn(mock(TransactionStatus.class));
    }

    @Test
    void successfulInsertIsClaimed() {
        assertThat(service.tryClaim("n-1")).isEqualTo(ClaimResult.CLAIMED);
    }

    @Test
    void uniqueConstraintViolationIsDuplicate() {
        when(repository.saveAndFlush(any())).thenThrow(new DataIntegrityViolationException("duplicate key"));
        assertThat(service.tryClaim("n-1")).isEqualTo(ClaimResult.DUPLICATE);
    }

    @Test
    void otherDataAccessErrorIsUnavailable() {
        when(repository.saveAndFlush(any())).thenThrow(new QueryTimeoutException("timeout"));
        assertThat(service.tryClaim("n-1")).isEqualTo(ClaimResult.UNAVAILABLE);
    }

    @Test
    void transactionThatCannotStartIsUnavailable() {
        when(transactionManager.getTransaction(any())).thenThrow(new CannotCreateTransactionException("db down"));
        assertThat(service.tryClaim("n-1")).isEqualTo(ClaimResult.UNAVAILABLE);
    }

    @Test
    void releaseClaimSucceeds() {
        assertThat(service.releaseClaim("n-1")).isTrue();
        verify(repository).deleteById("n-1");
    }

    @Test
    void releaseClaimReturnsFalseOnDataAccessError() {
        doThrow(new QueryTimeoutException("timeout")).when(repository).deleteById(any());
        assertThat(service.releaseClaim("n-1")).isFalse();
    }

    @Test
    void releaseClaimReturnsFalseWhenTransactionCannotStart() {
        when(transactionManager.getTransaction(any())).thenThrow(new CannotCreateTransactionException("db down"));
        assertThat(service.releaseClaim("n-1")).isFalse();
    }
}
