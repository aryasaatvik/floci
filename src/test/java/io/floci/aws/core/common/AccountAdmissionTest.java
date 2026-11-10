package io.floci.aws.core.common;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AccountAdmissionTest {

    @Test
    void everyAccountARequestActsInIsAdmitted() {
        RequestContext context = new RequestContext();
        context.setAccountId("111111111111");
        List<String> admitted = new ArrayList<>();

        context.admitAccountsWith(admitted::add);
        context.setAccountId("222222222222");
        context.asAccount("333333333333", () -> null);

        assertEquals(List.of("111111111111", "222222222222", "333333333333"), admitted.stream().distinct().toList());
    }
}
