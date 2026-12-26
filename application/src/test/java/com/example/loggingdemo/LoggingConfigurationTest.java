package com.example.loggingdemo;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;

class LoggingConfigurationTest {
    private Element root(String file) throws Exception {
        var factory=DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        Path path=file.equals("final") ? Path.of("src/main/resources/logback-spring.xml")
                : Path.of("../docs/"+file);
        var doc=factory.newDocumentBuilder().parse(path.toFile());
        return doc.getDocumentElement();
    }

    private static List<Element> elements(Element parent, String tag) {
        var nodes=parent.getElementsByTagName(tag); var found=new ArrayList<Element>();
        for (int i=0;i<nodes.getLength();i++) found.add((Element)nodes.item(i));
        return found;
    }

    @Test void finalUsesOneBoundedNonblockingOuterReferenceAndRetainsMetadata() throws Exception {
        Element root=root("final");
        var appenders=elements(root,"appender");
        assertTrue(appenders.stream().anyMatch(a->a.getAttribute("name").equals("ASYNC_LOGSTASH") && a.getAttribute("class").equals("ch.qos.logback.classic.AsyncAppender")));
        Element async=appenders.stream().filter(a->a.getAttribute("name").equals("ASYNC_LOGSTASH")).findFirst().orElseThrow();
        assertEquals("${OUTER_SIZE}",elements(async,"queueSize").get(0).getTextContent());
        assertEquals("0",elements(async,"discardingThreshold").get(0).getTextContent());
        assertEquals("true",elements(async,"neverBlock").get(0).getTextContent());
        assertEquals("15000",elements(async,"maxFlushTime").get(0).getTextContent());
        assertEquals("false",elements(async,"includeCallerData").get(0).getTextContent());
        assertEquals("LOGSTASH",elements(async,"appender-ref").get(0).getAttribute("ref"));
        var roots=elements(root,"root"); assertEquals(1,roots.size());
        var refs=elements(roots.get(0),"appender-ref");
        assertEquals(1L,refs.stream().filter(r->r.getAttribute("ref").equals("ASYNC_LOGSTASH")).count());
        assertEquals(0L,refs.stream().filter(r->r.getAttribute("ref").equals("LOGSTASH")).count());
        assertTrue(java.nio.file.Files.readString(Path.of("src/main/resources/logback-spring.xml")).contains("\"env\":\"production\""));
    }

    @Test void legacyDirectAndBlockingComparisonAreSeparate() throws Exception {
        Element legacy=root("legacy/logback-baseline.xml");
        assertTrue(elements(elements(legacy,"root").get(0),"appender-ref").stream()
                .anyMatch(ref->ref.getAttribute("ref").equals("LOGSTASH")));
        Element blocking=root("experiments/logback-blocking.xml");
        Element app=elements(blocking,"appender").stream().filter(a->a.getAttribute("name").equals("BLOCKING_ASYNC")).findFirst().orElseThrow();
        assertEquals("false",elements(app,"neverBlock").get(0).getTextContent());
        assertEquals("LOGSTASH",elements(app,"appender-ref").get(0).getAttribute("ref"));
        assertTrue(elements(elements(blocking,"root").get(0),"appender-ref").stream()
                .anyMatch(ref->ref.getAttribute("ref").equals("BLOCKING_ASYNC")));
    }
}
