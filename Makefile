JAR=target/feedreader-1.0-SNAPSHOT-jar-with-dependencies.jar
MAIN=main.FeedReaderMain

.PHONY: all build run run-ne run-all clean full full-ne

all: build

build:
	mvn clean package

run: build
	java --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
	     --add-opens java.base/java.lang=ALL-UNNAMED \
	     --add-opens java.base/java.lang.reflect=ALL-UNNAMED \
	     --add-opens java.base/java.io=ALL-UNNAMED \
	     --add-opens java.base/java.util=ALL-UNNAMED \
	     --add-opens java.base/sun.security.action=ALL-UNNAMED \
	     --add-opens java.base/sun.security.util=ALL-UNNAMED \
	     -jar $(JAR)

run-ne: build
	java --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
	     --add-opens java.base/java.lang=ALL-UNNAMED \
	     --add-opens java.base/java.lang.reflect=ALL-UNNAMED \
	     --add-opens java.base/java.io=ALL-UNNAMED \
	     --add-opens java.base/java.util=ALL-UNNAMED \
	     --add-opens java.base/sun.security.action=ALL-UNNAMED \
	     --add-opens java.base/sun.security.util=ALL-UNNAMED \
	     -jar $(JAR) -ne

run-all: build
	$(MAKE) run
	$(MAKE) run-ne

clean:
	mvn clean

full:
	mvn compile
	mvn clean package
	$(MAKE) run

full-ne:
	mvn compile
	mvn clean package
	$(MAKE) run-ne
