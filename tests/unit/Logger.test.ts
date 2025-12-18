import { Logger } from "../../src/lib/Logger";
import { Address } from "../../src/lib/Address";
import { NodeType } from "../../src/lib/types";

describe("Logger", () => {
  let logger: Logger;
  let address: Address;
  let consoleLogSpy: jest.SpyInstance;

  beforeEach(() => {
    address = new Address("127.0.0.1", 5001);
    logger = new Logger(address, NodeType.FOLLOWER);
    consoleLogSpy = jest.spyOn(console, "log").mockImplementation();
  });

  afterEach(() => {
    consoleLogSpy.mockRestore();
  });

  describe("constructor", () => {
    it("should create logger with address and node type", () => {
      expect(logger).toBeDefined();
    });

    it("should create logger for different node types", () => {
      const leaderLogger = new Logger(address, NodeType.LEADER);
      const candidateLogger = new Logger(address, NodeType.CANDIDATE);
      const followerLogger = new Logger(address, NodeType.FOLLOWER);

      expect(leaderLogger).toBeDefined();
      expect(candidateLogger).toBeDefined();
      expect(followerLogger).toBeDefined();
    });
  });

  describe("setNodeType", () => {
    it("should update node type", () => {
      logger.setNodeType(NodeType.LEADER);
      logger.info("test message");

      expect(consoleLogSpy).toHaveBeenCalled();
      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("LEADER");
    });

    it("should change from FOLLOWER to CANDIDATE", () => {
      logger.info("as follower");
      expect(consoleLogSpy.mock.calls[0][0]).toContain("FOLLOWER");

      logger.setNodeType(NodeType.CANDIDATE);
      logger.info("as candidate");
      expect(consoleLogSpy.mock.calls[1][0]).toContain("CANDIDATE");
    });

    it("should change from CANDIDATE to LEADER", () => {
      logger.setNodeType(NodeType.CANDIDATE);
      logger.info("as candidate");
      expect(consoleLogSpy.mock.calls[0][0]).toContain("CANDIDATE");

      logger.setNodeType(NodeType.LEADER);
      logger.info("as leader");
      expect(consoleLogSpy.mock.calls[1][0]).toContain("LEADER");
    });
  });

  describe("info", () => {
    it("should log info message with timestamp", () => {
      logger.info("test message");

      expect(consoleLogSpy).toHaveBeenCalledTimes(1);
      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toMatch(/\[\d{2}:\d{2}:\d{2}\]/); // Timestamp format
    });

    it("should include address in log", () => {
      logger.info("test message");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("[127.0.0.1:5001]");
    });

    it("should include node type in log", () => {
      logger.info("test message");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("FOLLOWER");
    });

    it("should include the actual message", () => {
      logger.info("test message");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("test message");
    });

    it("should log different messages", () => {
      logger.info("first message");
      logger.info("second message");

      expect(consoleLogSpy).toHaveBeenCalledTimes(2);
      expect(consoleLogSpy.mock.calls[0][0]).toContain("first message");
      expect(consoleLogSpy.mock.calls[1][0]).toContain("second message");
    });

    it("should apply LEADER color code", () => {
      logger.setNodeType(NodeType.LEADER);
      logger.info("leader message");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("\x1b[32m"); // Green color for leader
      expect(logMessage).toContain("\x1b[0m"); // Reset color
    });

    it("should apply CANDIDATE color code", () => {
      logger.setNodeType(NodeType.CANDIDATE);
      logger.info("candidate message");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("\x1b[33m"); // Yellow color for candidate
    });

    it("should apply FOLLOWER color code", () => {
      logger.info("follower message");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("\x1b[36m");
    });
  });

  describe("error", () => {
    it("should log error message with timestamp", () => {
      logger.error("error message");

      expect(consoleLogSpy).toHaveBeenCalledTimes(1);
      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toMatch(/\[\d{2}:\d{2}:\d{2}\]/);
    });

    it("should include address in error log", () => {
      logger.error("error message");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("[127.0.0.1:5001]");
    });

    it("should include ERROR tag in red", () => {
      logger.error("error message");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("\x1b[31m");
      expect(logMessage).toContain("ERROR");
      expect(logMessage).toContain("\x1b[0m"); 
    });

    it("should include the error message", () => {
      logger.error("something went wrong");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      expect(logMessage).toContain("something went wrong");
    });

    it("should log multiple error messages", () => {
      logger.error("first error");
      logger.error("second error");

      expect(consoleLogSpy).toHaveBeenCalledTimes(2);
      expect(consoleLogSpy.mock.calls[0][0]).toContain("first error");
      expect(consoleLogSpy.mock.calls[1][0]).toContain("second error");
    });
  });

  describe("mixed logging", () => {
    it("should handle both info and error logs", () => {
      logger.info("info message");
      logger.error("error message");
      logger.info("another info");

      expect(consoleLogSpy).toHaveBeenCalledTimes(3);
      expect(consoleLogSpy.mock.calls[0][0]).toContain("info message");
      expect(consoleLogSpy.mock.calls[1][0]).toContain("ERROR");
      expect(consoleLogSpy.mock.calls[2][0]).toContain("another info");
    });
  });

  describe("different addresses", () => {
    it("should log with different addresses", () => {
      const logger1 = new Logger(
        new Address("127.0.0.1", 5001),
        NodeType.LEADER
      );
      const logger2 = new Logger(
        new Address("127.0.0.1", 5002),
        NodeType.FOLLOWER
      );

      logger1.info("from node 1");
      logger2.info("from node 2");

      expect(consoleLogSpy).toHaveBeenCalledTimes(2);
      expect(consoleLogSpy.mock.calls[0][0]).toContain("127.0.0.1:5001");
      expect(consoleLogSpy.mock.calls[1][0]).toContain("127.0.0.1:5002");
    });

    it("should distinguish different node types with same address", () => {
      const logger1 = new Logger(address, NodeType.LEADER);
      const logger2 = new Logger(address, NodeType.FOLLOWER);

      logger1.info("leader message");
      logger2.info("follower message");

      expect(consoleLogSpy.mock.calls[0][0]).toContain("LEADER");
      expect(consoleLogSpy.mock.calls[1][0]).toContain("FOLLOWER");
    });
  });

  describe("log message format", () => {
    it("should have correct format: [time] [address] [type] message", () => {
      logger.info("test");

      const logMessage = consoleLogSpy.mock.calls[0][0];
      const formatRegex = /\[\d{2}:\d{2}:\d{2}\] \[[\d.]+:\d+\] \[.*\] .+/;
      expect(logMessage).toMatch(formatRegex);
    });
  });
});
