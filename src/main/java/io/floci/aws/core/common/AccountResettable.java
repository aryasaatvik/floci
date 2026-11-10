package io.floci.aws.core.common;

/**
 * A service that keeps something of an account outside its storage, for the scoped account reset and
 * reclaim. Unlike {@link AccountPurgeable}, which closes an account for good, the account stays usable.
 */
public interface AccountResettable {

    /**
     * Refuses, with a 409 {@link AwsException}, while {@code accountId} has work a reset would have to
     * interrupt, or keeps something that cannot be removed without touching another account. Changes nothing.
     */
    default void checkAccountReset(String accountId) {}

    /**
     * Removes what the service keeps outside its storage for {@code accountId}. The account's stored records
     * are still there to read and are deleted afterwards.
     */
    default void resetAccount(String accountId) {}
}
