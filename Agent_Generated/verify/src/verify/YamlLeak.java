package verify;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;

/**
 * 라이브러리 jar에 포함된 application.yaml이 소비 애플리케이션 설정에 섞이는지 확인.
 * 클래스패스 구성(소비자 리소스 디렉터리 -> 라이브러리 jar)은 실행 스크립트에서 케이스별로 바꾼다.
 */
public class YamlLeak {
    @Configuration
    public static class Empty { }

    public static void main(String[] args) {
        System.setProperty("org.springframework.boot.logging.LoggingSystem", "none");
        SpringApplication app = new SpringApplication(Empty.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.setBannerMode(org.springframework.boot.Banner.Mode.OFF);
        app.setLogStartupInfo(false);
        try (ConfigurableApplicationContext c = app.run()) {
            System.out.println("[" + args[0] + "] spring.application.name = " + c.getEnvironment().getProperty("spring.application.name")
                    + " | LMAX.list.size = " + c.getEnvironment().getProperty("LMAX.list.size"));
        }
    }
}
