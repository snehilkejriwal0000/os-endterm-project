import java.util.*;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;

public class Main {
    public static void main(String[] args) throws Exception {
        String currentDirectory = System.getProperty("user.dir");
        List<Job> backgroundJobs = new ArrayList<>();
        System.out.print("$ ");

        Scanner scanner = new Scanner(System.in);

        while (true) {
            String input = scanner.nextLine();
            List<String> tokens = tokenize(input);
            Redirection redirection = parseRedirection(tokens);

            if (redirection.hasCommandRedirection) {
                tokens = redirection.commandTokens;
            }

            boolean isBackgroundJob = false;

            if (!tokens.isEmpty() && tokens.get(tokens.size() - 1).equals("&")) {
                tokens = new ArrayList<>(tokens.subList(0, tokens.size() - 1));
                isBackgroundJob = true;
            }

            List<List<String>> pipelineStages = splitPipelineStages(tokens);

            if (pipelineStages.size() > 1) {
                runPipeline(pipelineStages, currentDirectory);
            } else if (tokens.isEmpty()) {
                // Nothing to execute; still reap before the next prompt.
            } else {
                String command = tokens.get(0);

                if (command.equals("exit")) {
                    break;
                } else if (command.equals("echo")) {
                    writeStdout(String.join(" ", tokens.subList(1, tokens.size())), redirection.stdoutTarget,
                            redirection.stdoutAppend);
                } else if (command.equals("jobs")) {
                    List<JobView> jobViews = snapshotJobs(backgroundJobs);

                    for (JobView jobView : jobViews) {
                        String status = jobView.done ? "Done" : "Running";
                        writeStdout(jobView.job.format(jobView.marker, status, !jobView.done), redirection.stdoutTarget,
                                redirection.stdoutAppend);
                    }

                    removeCompletedJobs(backgroundJobs);
                } else if (command.equals("cd")) {
                    if (tokens.size() < 2) {
                        writeStderr("cd: : No such file or directory", redirection.stderrTarget,
                                redirection.stderrAppend);
                    } else {
                        String directory = tokens.get(1);

                        if (directory.equals("~")) {
                            directory = System.getenv("HOME");
                        }

                        File targetDirectory = new File(directory);

                        if (!targetDirectory.isAbsolute()) {
                            targetDirectory = new File(currentDirectory, directory);
                        }

                        if (targetDirectory.exists() && targetDirectory.isDirectory()) {
                            currentDirectory = targetDirectory.getCanonicalPath();
                        } else {
                            writeStderr("cd: " + directory + ": No such file or directory", redirection.stderrTarget,
                                    redirection.stderrAppend);
                        }
                    }
                } else if (command.equals("pwd")) {
                    writeStdout(currentDirectory, redirection.stdoutTarget, redirection.stdoutAppend);
                } else if (command.equals("type")) {
                    if (tokens.size() < 2) {
                        writeStderr("type: not found", redirection.stderrTarget, redirection.stderrAppend);
                    } else {
                        String typeCommand = tokens.get(1);

                        if (isBuiltin(typeCommand)) {
                            writeStdout(typeCommand + " is a shell builtin", redirection.stdoutTarget,
                                    redirection.stdoutAppend);
                        } else {
                            String executablePath = findExecutable(typeCommand);

                            if (executablePath != null) {
                                writeStdout(typeCommand + " is " + executablePath, redirection.stdoutTarget,
                                        redirection.stdoutAppend);
                            } else {
                                writeStderr(typeCommand + ": not found", redirection.stderrTarget,
                                        redirection.stderrAppend);
                            }
                        }
                    }
                } else {
                    if (isBackgroundJob) {
                        BackgroundCommandResult result = runCommandInBackground(tokens, currentDirectory, redirection);
                        int jobNumber = nextJobNumber(backgroundJobs);
                        backgroundJobs.add(new Job(jobNumber, result.pid, result.commandDisplay, result.process));
                        System.out.println(
                                "[" + backgroundJobs.get(backgroundJobs.size() - 1).jobNumber + "] " + result.pid);
                    } else {
                        runCommand(tokens, currentDirectory, redirection, false);
                    }
                }
            }

            reapAutomatically(backgroundJobs);
            System.out.print("$ ");
        }
    }

    private static boolean isBuiltin(String command) {
        return command.equals("echo") || command.equals("exit") || command.equals("type") || command.equals("pwd")
                || command.equals("jobs");
    }

    private static String findExecutable(String command) {
        String path = System.getenv("PATH");

        if (path == null) {
            return null;
        }

        for (String directory : path.split(File.pathSeparator)) {
            File candidate = new File(directory, command);

            if (candidate.exists() && candidate.canExecute()) {
                return candidate.getPath();
            }
        }

        return null;
    }

    private static void runCommand(List<String> parts, String currentDirectory, Redirection redirection,
            boolean isBackgroundJob) throws IOException, InterruptedException {
        runCommandInternal(parts, currentDirectory, redirection, isBackgroundJob);
    }

    private static void runPipeline(List<List<String>> stages, String currentDirectory)
            throws IOException, InterruptedException {
        boolean allExternal = true;

        for (List<String> stage : stages) {
            if (isBuiltin(stage.get(0))) {
                allExternal = false;
                break;
            }
        }

        if (allExternal) {
            List<ProcessBuilder> pipeline = new ArrayList<>();

            for (List<String> stage : stages) {
                String executablePath = findExecutable(stage.get(0));

                if (executablePath == null) {
                    writeStderr(stage.get(0) + ": command not found", null, false);
                    return;
                }

                ProcessBuilder builder = new ProcessBuilder(stage);
                builder.directory(new File(currentDirectory));
                builder.redirectError(ProcessBuilder.Redirect.INHERIT);
                pipeline.add(builder);
            }

            List<Process> processes = ProcessBuilder.startPipeline(pipeline);

            Thread outputThread = new Thread(() -> {
                try (InputStream input = processes.get(processes.size() - 1).getInputStream()) {
                    input.transferTo(System.out);
                } catch (IOException ignored) {
                    // If the last process exits early, the pipeline can finish normally.
                }
            });

            outputThread.start();
            processes.get(processes.size() - 1).waitFor();

            for (Process process : processes) {
                process.waitFor();
            }

            outputThread.join();

            return;
        }

        byte[] currentInput = new byte[0];

        for (int i = 0; i < stages.size(); i++) {
            List<String> stage = stages.get(i);
            boolean lastStage = i == stages.size() - 1;

            if (isBuiltin(stage.get(0))) {
                String builtinOutput = runBuiltinForPipeline(stage, currentDirectory);

                if (builtinOutput == null) {
                    currentInput = new byte[0];
                } else {
                    currentInput = builtinOutput.getBytes();
                }

                if (lastStage && currentInput.length > 0) {
                    System.out.print(new String(currentInput));
                }
            } else {
                currentInput = captureExternalOutput(stage, currentDirectory, currentInput);

                if (lastStage && currentInput.length > 0) {
                    System.out.print(new String(currentInput));
                }
            }
        }
    }

    private static String runBuiltinForPipeline(List<String> tokens, String currentDirectory) throws IOException {
        String command = tokens.get(0);

        if (command.equals("echo")) {
            return String.join(" ", tokens.subList(1, tokens.size())) + System.lineSeparator();
        }

        if (command.equals("type")) {
            if (tokens.size() < 2) {
                return null;
            }

            String typeCommand = tokens.get(1);

            if (isBuiltin(typeCommand)) {
                return typeCommand + " is a shell builtin" + System.lineSeparator();
            }

            String executablePath = findExecutable(typeCommand);

            if (executablePath != null) {
                return typeCommand + " is " + executablePath + System.lineSeparator();
            }

            writeStderr(typeCommand + ": not found", null, false);
            return null;
        }

        if (command.equals("pwd")) {
            return currentDirectory + System.lineSeparator();
        }

        return null;
    }

    private static byte[] captureExternalOutput(List<String> command, String currentDirectory, byte[] inputBytes)
            throws IOException, InterruptedException {
        String executablePath = findExecutable(command.get(0));

        if (executablePath == null) {
            writeStderr(command.get(0) + ": command not found", null, false);
            return new byte[0];
        }

        ProcessBuilder builder = new ProcessBuilder(command);
        builder.directory(new File(currentDirectory));
        builder.redirectError(ProcessBuilder.Redirect.INHERIT);
        builder.redirectOutput(ProcessBuilder.Redirect.PIPE);
        builder.redirectInput(ProcessBuilder.Redirect.PIPE);

        Process process = builder.start();
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

        try (OutputStream input = process.getOutputStream()) {
            if (inputBytes != null && inputBytes.length > 0) {
                input.write(inputBytes);
                input.flush();
            }
        }

        try (InputStream input = process.getInputStream()) {
            input.transferTo(outputStream);
        }

        process.waitFor();
        return outputStream.toByteArray();
    }

    private static List<List<String>> splitPipelineStages(List<String> tokens) {
        List<List<String>> stages = new ArrayList<>();
        List<String> currentStage = new ArrayList<>();

        for (String token : tokens) {
            if (token.equals("|")) {
                if (!currentStage.isEmpty()) {
                    stages.add(currentStage);
                    currentStage = new ArrayList<>();
                }
            } else {
                currentStage.add(token);
            }
        }

        if (!currentStage.isEmpty()) {
            stages.add(currentStage);
        }

        return stages;
    }

    private static BackgroundCommandResult runCommandInBackground(List<String> parts, String currentDirectory,
            Redirection redirection) throws IOException, InterruptedException {
        return runCommandInternal(parts, currentDirectory, redirection, true);
    }

    private static BackgroundCommandResult runCommandInternal(List<String> parts, String currentDirectory,
            Redirection redirection, boolean isBackgroundJob) throws IOException, InterruptedException {
        String command = parts.get(0);

        if (isBuiltin(command)) {
            writeStderr(command + ": command not found", redirection.stderrTarget, redirection.stderrAppend);
            return null;
        }

        String executablePath = findExecutable(command);

        if (executablePath == null) {
            writeStderr(command + ": command not found", redirection.stderrTarget, redirection.stderrAppend);
            return null;
        }

        List<String> commandParts = new ArrayList<>();
        commandParts.add(command);

        for (int i = 1; i < parts.size(); i++) {
            commandParts.add(parts.get(i));
        }

        ProcessBuilder processBuilder = new ProcessBuilder(commandParts);
        processBuilder.directory(new File(currentDirectory));

        if (redirection.stdoutTarget != null) {
            if (redirection.stdoutAppend) {
                processBuilder.redirectOutput(ProcessBuilder.Redirect.appendTo(redirection.stdoutTarget));
            } else {
                processBuilder.redirectOutput(redirection.stdoutTarget);
            }
        } else {
            processBuilder.redirectOutput(ProcessBuilder.Redirect.INHERIT);
        }

        if (redirection.stderrTarget != null) {
            if (redirection.stderrAppend) {
                processBuilder.redirectError(ProcessBuilder.Redirect.appendTo(redirection.stderrTarget));
            } else {
                processBuilder.redirectError(redirection.stderrTarget);
            }
        } else {
            processBuilder.redirectError(ProcessBuilder.Redirect.INHERIT);
        }

        Process process = processBuilder.start();

        if (isBackgroundJob) {
            return new BackgroundCommandResult(process.pid(), String.join(" ", parts), process);
        }

        process.waitFor();
        return null;
    }

    private static void writeStdout(String output, File targetFile, boolean append) throws IOException {
        if (targetFile == null) {
            System.out.println(output);
            return;
        }

        try (FileWriter fileWriter = new FileWriter(targetFile, append)) {
            fileWriter.write(output);
            fileWriter.write(System.lineSeparator());
        }
    }

    private static void writeStderr(String output, File targetFile, boolean append) throws IOException {
        if (targetFile == null) {
            System.err.println(output);
            return;
        }

        try (FileWriter fileWriter = new FileWriter(targetFile, append)) {
            fileWriter.write(output);
            fileWriter.write(System.lineSeparator());
        }
    }

    private static void reapAutomatically(List<Job> backgroundJobs) throws IOException {
        List<JobView> jobViews = snapshotJobs(backgroundJobs);

        for (JobView jobView : jobViews) {
            if (jobView.done) {
                writeStdout(jobView.job.format(jobView.marker, "Done", false), null, false);
            }
        }

        removeCompletedJobs(backgroundJobs);
    }

    private static List<JobView> snapshotJobs(List<Job> backgroundJobs) {
        List<JobView> jobViews = new ArrayList<>();
        int totalJobs = backgroundJobs.size();

        for (int i = 0; i < backgroundJobs.size(); i++) {
            Job job = backgroundJobs.get(i);
            jobViews.add(new JobView(job, jobMarker(totalJobs, i), job.isDone()));
        }

        return jobViews;
    }

    private static void removeCompletedJobs(List<Job> backgroundJobs) {
        backgroundJobs.removeIf(Job::isDone);
    }

    private static Redirection parseRedirection(List<String> tokens) {
        List<String> commandTokens = new ArrayList<>();
        File stdoutTarget = null;
        boolean stdoutAppend = false;
        File stderrTarget = null;
        boolean stderrAppend = false;
        boolean hasCommandRedirection = false;

        for (int i = 0; i < tokens.size(); i++) {
            String token = tokens.get(i);

            if (token.equals(">") || token.equals("1>") || token.equals(">>") || token.equals("1>>")) {
                if (i + 1 < tokens.size()) {
                    stdoutTarget = resolvePath(tokens.get(i + 1));
                    stdoutAppend = token.equals(">>") || token.equals("1>>");
                    hasCommandRedirection = true;
                    i++;
                }
            } else if (token.equals("2>") || token.equals("2>>")) {
                if (i + 1 < tokens.size()) {
                    stderrTarget = resolvePath(tokens.get(i + 1));
                    stderrAppend = token.equals("2>>");
                    hasCommandRedirection = true;
                    i++;
                }
            } else {
                commandTokens.add(token);
            }
        }

        if (stdoutTarget != null) {
            if (stdoutAppend) {
                createOrAppend(stdoutTarget);
            } else {
                createOrTruncate(stdoutTarget);
            }
        }

        if (stderrTarget != null) {
            if (stderrAppend) {
                createOrAppend(stderrTarget);
            } else {
                createOrTruncate(stderrTarget);
            }
        }

        return new Redirection(hasCommandRedirection, stdoutTarget, stdoutAppend, stderrTarget, stderrAppend,
                commandTokens);
    }

    private static void createOrAppend(File targetFile) {
        try {
            if (targetFile.getParentFile() != null) {
                targetFile.getParentFile().mkdirs();
            }
            new FileWriter(targetFile, true).close();
        } catch (IOException exception) {
            throw new RuntimeException(exception);
        }
    }

    private static void createOrTruncate(File targetFile) {
        try {
            if (targetFile.getParentFile() != null) {
                targetFile.getParentFile().mkdirs();
            }
            new FileWriter(targetFile, false).close();
        } catch (IOException exception) {
            throw new RuntimeException(exception);
        }
    }

    private static File resolvePath(String path) {
        File file = new File(path);

        if (file.isAbsolute()) {
            return file;
        }

        return new File(System.getProperty("user.dir"), path);
    }

    private static List<String> tokenize(String input) {
        List<String> tokens = new ArrayList<>();
        StringBuilder currentToken = new StringBuilder();
        boolean inSingleQuotes = false;
        boolean inDoubleQuotes = false;
        boolean tokenStarted = false;

        for (int i = 0; i < input.length(); i++) {
            char currentCharacter = input.charAt(i);

            if (inDoubleQuotes && currentCharacter == '\\') {
                if (i + 1 < input.length()) {
                    char nextCharacter = input.charAt(i + 1);

                    if (nextCharacter == '"' || nextCharacter == '\\') {
                        currentToken.append(nextCharacter);
                        i++;
                    } else {
                        currentToken.append(currentCharacter);
                    }
                } else {
                    currentToken.append(currentCharacter);
                }
            } else if (!inSingleQuotes && !inDoubleQuotes && currentCharacter == '\\') {
                if (i + 1 < input.length()) {
                    currentToken.append(input.charAt(i + 1));
                    i++;
                    tokenStarted = true;
                } else {
                    currentToken.append(currentCharacter);
                    tokenStarted = true;
                }
            } else if (currentCharacter == '\'' && !inDoubleQuotes) {
                inSingleQuotes = !inSingleQuotes;
                tokenStarted = true;
            } else if (currentCharacter == '"' && !inSingleQuotes) {
                inDoubleQuotes = !inDoubleQuotes;
                tokenStarted = true;
            } else if (!inSingleQuotes && !inDoubleQuotes && currentCharacter == '|') {
                if (tokenStarted) {
                    tokens.add(currentToken.toString());
                    currentToken.setLength(0);
                    tokenStarted = false;
                }

                tokens.add("|");
            } else if (!inSingleQuotes && !inDoubleQuotes && Character.isWhitespace(currentCharacter)) {
                if (tokenStarted) {
                    tokens.add(currentToken.toString());
                    currentToken.setLength(0);
                    tokenStarted = false;
                }
            } else {
                currentToken.append(currentCharacter);
                tokenStarted = true;
            }
        }

        if (tokenStarted) {
            tokens.add(currentToken.toString());
        }

        return tokens;
    }

    private static class Redirection {
        private final boolean hasCommandRedirection;
        private final File stdoutTarget;
        private final boolean stdoutAppend;
        private final File stderrTarget;
        private final boolean stderrAppend;
        private final List<String> commandTokens;

        private Redirection(boolean hasCommandRedirection, File stdoutTarget, boolean stdoutAppend, File stderrTarget,
                boolean stderrAppend, List<String> commandTokens) {
            this.hasCommandRedirection = hasCommandRedirection;
            this.stdoutTarget = stdoutTarget;
            this.stdoutAppend = stdoutAppend;
            this.stderrTarget = stderrTarget;
            this.stderrAppend = stderrAppend;
            this.commandTokens = commandTokens;
        }
    }

    private static class Job {
        private final int jobNumber;
        private final long pid;
        private final String command;
        private final Process process;

        private Job(int jobNumber, long pid, String command, Process process) {
            this.jobNumber = jobNumber;
            this.pid = pid;
            this.command = command;
            this.process = process;
        }

        private boolean isDone() {
            return !process.isAlive();
        }

        private String format(String marker, String status, boolean includeBackgroundAmpersand) {
            String commandText = includeBackgroundAmpersand ? command + " &" : command;
            return String.format("[%d]%s  %-24s %s", jobNumber, marker, status, commandText);
        }
    }

    private static class BackgroundCommandResult {
        private final long pid;
        private final String commandDisplay;
        private final Process process;

        private BackgroundCommandResult(long pid, String commandDisplay, Process process) {
            this.pid = pid;
            this.commandDisplay = commandDisplay;
            this.process = process;
        }
    }

    private static class JobView {
        private final Job job;
        private final String marker;
        private final boolean done;

        private JobView(Job job, String marker, boolean done) {
            this.job = job;
            this.marker = marker;
            this.done = done;
        }
    }

    private static String jobMarker(int jobCount, int index) {
        if (index == jobCount - 1) {
            return "+";
        }

        if (index == jobCount - 2) {
            return "-";
        }

        return " ";
    }

    private static int nextJobNumber(List<Job> backgroundJobs) {
        int highestJobNumber = 0;

        for (Job job : backgroundJobs) {
            if (job.jobNumber > highestJobNumber) {
                highestJobNumber = job.jobNumber;
            }
        }

        return highestJobNumber + 1;
    }
}
