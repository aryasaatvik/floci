package io.floci.aws.lifecycle;

import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Local administration of one account's state. Not an AWS API. */
@Path("{prefix:(_floci|_localstack)}/state/accounts")
@Produces(MediaType.APPLICATION_JSON)
public class AccountStateController {

    private static final Pattern ACCOUNT_ID = Pattern.compile("[0-9]{12}");
    private static final String CONFIRM_HEADER = "X-Floci-Confirm-Account";

    private final AccountReclaim accounts;

    @Inject
    AccountStateController(AccountReclaim accounts) {
        this.accounts = accounts;
    }

    @POST
    @Path("/{accountId}/reset")
    public synchronized Response reset(@PathParam("accountId") String accountId) {
        if (!ACCOUNT_ID.matcher(accountId).matches()) {
            return invalidAccountId();
        }
        accounts.reset(accountId);
        return done(accountId);
    }

    @GET
    @Path("/{accountId}/reclaim")
    public Response previewReclaim(@PathParam("accountId") String accountId) throws IOException {
        if (!ACCOUNT_ID.matcher(accountId).matches()) {
            return invalidAccountId();
        }
        return Response.ok(accounts.preview(accountId)).build();
    }

    @POST
    @Path("/{accountId}/reclaim")
    public synchronized Response reclaim(@PathParam("accountId") String accountId,
                                         @HeaderParam(CONFIRM_HEADER) List<String> confirm) throws IOException {
        if (!ACCOUNT_ID.matcher(accountId).matches()) {
            return invalidAccountId();
        }
        if (!List.of(accountId).equals(confirm)) {
            return Response.status(400)
                    .entity(Map.of("error", CONFIRM_HEADER + " must match accountId")).build();
        }
        if (!accounts.reclaim(accountId)) {
            return Response.status(409).entity(Map.of("error", "account-busy", "accountId", accountId)).build();
        }
        return done(accountId);
    }

    private static Response invalidAccountId() {
        return Response.status(400).entity(Map.of("error", "accountId must contain exactly 12 ASCII digits")).build();
    }

    private static Response done(String accountId) {
        return Response.ok(Map.of("status", "OK", "accountId", accountId)).build();
    }
}
