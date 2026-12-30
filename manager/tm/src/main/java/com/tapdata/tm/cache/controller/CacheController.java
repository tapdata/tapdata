package com.tapdata.tm.cache.controller;

import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.config.security.UserDetail;
import jakarta.servlet.http.HttpServletResponse;
import lombok.Setter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.springframework.web.servlet.ModelAndView;
import org.thymeleaf.spring6.SpringTemplateEngine;

import java.io.IOException;


@Controller("/cache")
@Setter(onMethod_ = {@Autowired})
public class CacheController extends BaseController {
    private SpringTemplateEngine templateEngine;

    @RequestMapping
    public ModelAndView cacheIndex() throws IOException {
        if (!isAdminAuthorized()) {
            return null;
        }
        templateEngine.clearTemplateCache();
        return new ModelAndView("cache/index");
    }

    @RequestMapping("/clear")
    public ModelAndView clear() throws IOException {
        if (!isAdminAuthorized()) {
            return null;
        }
        templateEngine.clearTemplateCache();
        return new ModelAndView("redirect:/cache");
    }

    private boolean isAdminAuthorized() throws IOException {
        UserDetail user = getLoginUser();
        if (user == null || !user.isRoot()) {
            ServletRequestAttributes attrs = (ServletRequestAttributes) RequestContextHolder.currentRequestAttributes();
            HttpServletResponse response = attrs.getResponse();
            if (response != null) {
                response.sendError(HttpServletResponse.SC_FORBIDDEN, "NotAuthorized");
            }
            return false;
        }
        return true;
    }
}
