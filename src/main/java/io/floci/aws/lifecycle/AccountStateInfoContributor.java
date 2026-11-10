package io.floci.aws.lifecycle;

import jakarta.enterprise.context.ApplicationScoped;

import java.util.Map;

/** Advertises the scoped account reset and reclaim in {@code /_floci/info}, so a client need not probe for them. */
@ApplicationScoped
public class AccountStateInfoContributor implements InfoContributor {

    @Override
    public Section section() {
        return Section.TRAILING;
    }

    @Override
    public void contribute(Map<String, Object> body) {
        body.put("capabilities", Map.of("accountStateReset", true, "accountStateReclaim", true));
    }
}
