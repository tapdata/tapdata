package com.tapdata.tm.index;

import com.tapdata.tm.base.annotation.IgnoreLogin;
import com.tapdata.tm.base.controller.BaseController;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.utils.WebUtils;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.ResponseBody;

import jakarta.servlet.http.HttpServletRequest;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collection;

/**
 * @author lg&lt;lirufei0808@gmail.com&gt;
 * create at 2021/11/16 上午10:29
 */
@Controller
@Slf4j
public class IndexController extends BaseController {

    @Value("${application.title}")
    private String name;
    @Value("${application.version}")
    private String mainVersion;
    @Value("${application.commit_version}")
    private String commitVersion;
    @Value("${application.build}")
    private String build;

    @Autowired
    @Qualifier("memoryCache")
    private CacheManager memoryCache;

    @IgnoreLogin
    @GetMapping
    public String index() {
        return "forward:/index.html";
    }

    @IgnoreLogin
    @GetMapping({"/docs", "/docs/"})
    public String forwardDocs() {
        return "forward:/docs/index.html";
    }

    @IgnoreLogin
    @GetMapping({"/docs/en", "/docs/en/"})
    public String forwardDocsEn() {
        return "forward:/docs/en/index.html";
    }

    @IgnoreLogin
    @GetMapping("/docs/**/{path:[^\\.]*}")
    public String deepForwardDocs(HttpServletRequest request) {
        String requestPath = request.getRequestURI();

        if (!requestPath.endsWith("/")) {
            requestPath += "/";
        }

        return "forward:" + requestPath + "index.html";
    }

    @IgnoreLogin
    @GetMapping("/version")
    @ResponseBody
    public String version(HttpServletRequest request){
        String ip = WebUtils.getRealIpAddress(request);
        return String.format(
                "{\"name\": \"%s\", \"mainVersion\": \"%s\", \"commitVersion\": \"%s\", \"build\": \"%s\", \"clientIp\": \"%s\"}",
                name, mainVersion, commitVersion, build, ip);
    }

    @IgnoreLogin
    @GetMapping("/health")
    @ResponseBody
    public ResponseMessage<Boolean> health() {
        return new ResponseMessage<>();
    }

    @GetMapping("/cache/{name}")
    @ResponseBody
    public ResponseMessage<String> cache(@PathVariable String name, HttpServletResponse response) {
        UserDetail user = getLoginUser();
        if (user == null || !user.isRoot()) {
            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
            return failed("NotAuthorized");
        }

        Collection<String> cacheNames = "all".equalsIgnoreCase(name) ?
                memoryCache.getCacheNames() : Arrays.asList(name.split(","));
        if (cacheNames.size() > 0) {
            cacheNames.forEach(n -> {
                Cache cache = memoryCache.getCache(n);
                if (cache != null) {
                    cache.clear();
                }
            });
        }

        ResponseMessage<String> resp = new ResponseMessage<>();
        try {
            resp.setData(java.net.InetAddress.getLocalHost().getHostName());
        } catch (UnknownHostException e) {
            e.printStackTrace();
        }
        return resp;
    }
}
