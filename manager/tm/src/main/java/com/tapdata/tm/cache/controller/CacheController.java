package com.tapdata.tm.cache.controller;

import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.config.security.UserDetail;
import jakarta.servlet.http.HttpServletResponse;
import lombok.Setter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.RequestMapping;
import org.thymeleaf.spring6.SpringTemplateEngine;

import java.io.IOException;


@Controller("/cache")
@Setter(onMethod_ = {@Autowired})
public class CacheController extends BaseController {
    private SpringTemplateEngine templateEngine;

    @RequestMapping
    public String cacheIndex(HttpServletResponse response) throws IOException {
        if (!isAdminAuthorized(response)) {
            return null;
        }
        templateEngine.clearTemplateCache();
        return "cache/index";
    }

    @RequestMapping("/clear")
    public String clear(HttpServletResponse response) throws IOException {
        if (!isAdminAuthorized(response)) {
            return null;
        }
        templateEngine.clearTemplateCache();
        return "redirect:/cache";
    }

    private boolean isAdminAuthorized(HttpServletResponse response) throws IOException {
        UserDetail user = getLoginUser();
        if (user == null || !user.isRoot()) {
            response.sendError(HttpServletResponse.SC_FORBIDDEN, "NotAuthorized");
            return false;
        }
        return true;
    }
}
