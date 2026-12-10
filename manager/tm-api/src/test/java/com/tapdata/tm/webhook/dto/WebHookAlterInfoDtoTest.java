package com.tapdata.tm.webhook.dto;

import com.tapdata.tm.commons.alarm.AlarmComponentEnum;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import static org.junit.jupiter.api.Assertions.assertEquals;


class WebHookAlterInfoDtoTest {
    @Test
    void testWithStatusTxt() {
        WebHookAlterInfoDto dto = new WebHookAlterInfoDto();
        dto.setComponent(AlarmComponentEnum.FE);
        dto.withComponentTxt(AlarmComponentEnum.FE);
        Assertions.assertEquals("引擎", dto.getComponentTxt());
    }
    @Test
    void testWithOtherStatusTxt() {
        WebHookAlterInfoDto dto = new WebHookAlterInfoDto();
        dto.withComponentTxt(null);
        Assertions.assertEquals("-", dto.getComponentTxt());
    }
    @Test
    void customQueryMetricTextKeepsExistingValueAlarmRouting() {
        WebHookAlterInfoDto dto = new WebHookAlterInfoDto();
        dto.setSummary("INSPECT_CUSTOM_QUERY_ERROR");
        dto.withMetricTxt(AlarmKeyEnum.INSPECT_VALUE_ERROR);
        assertEquals("自定义查询校验结果的差异行/结果组数大于阈值", dto.getMetricTxt());
        for (String summary : new String[]{null, "INSPECT_VALUE_ERROR", "INSPECT_VALUE_JOIN_ERROR"}) {
            dto.setSummary(summary);
            dto.withMetricTxt(AlarmKeyEnum.INSPECT_VALUE_ERROR);
            assertEquals("值校验结果的表数据差大于阈值", dto.getMetricTxt());
        }
    }
}
