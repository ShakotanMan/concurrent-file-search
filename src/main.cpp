/**
    @mainpage CS 361 - Homework 7
    @section Description

    This program takes in a target substring and, optionally, a starting search directory, and
   recursively searches through each directory entry for `cc`, `c`, `cpp`, `h`, `hpp`, `sh`, `py`,
   and `txt` files that contain the substring. It reports back each file and line that the substring
   was found on.
*/
/**
    @file
    @author Dylan Ferareza <df588@drexel.edu>
    @date November 21, 2025
    @section DESCRIPTION

    This file contains all the logic that uses channels to maintain a threadsafe printing thread,
   threadsafe producer thread that iterates through a diretory, and threadsafe receiver threads that
   run concurrent file searches on each file that is pushed by the producer thread.
*/
#include "channel.h"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

/**
    A structure to hold data relevant to constructing a printable message through the printer
   thread.
 */
struct message {
    std::thread::id threadId; /**< The ID of the thread that created the message. */
    std::string matchedLine;  /**< The string that the substring was found in. */
    int matchedLineNumber;    /**< The line number of the string that the substring was found in */
    std::filesystem::path filePath; /**< The file that the substring was found in */
};
/**
    The printer subroutine that reads messages that are published to the printing channel and prints
   each message to `stdout`.
    @param printingChannel is the channel that the messages are transmitted through.
 */
void printer(channel<message> *printingChannel);
/**
    The producer subroutine that recurses through the `startingDirectory` and pushes relevant file
   paths to the `fileChannel`.
   @param fileChannel is the channel that file paths are pushed to.
   @param startingDirectory is the starting directory from which the search starts.
 */
void producer(channel<std::filesystem::path> *fileChannel, std::string startingDirectory);
/**
    The receiver subroutine that receives messages from the `fileChannel`, searches for matches, and
   if there is a match a `message` struct is filled with data and sent to the `printingChannel` to
   be printed when the printing thread is available.
   @param printingChannel is the channel that receiver threads send message data to when a match is
   found
   @param fileChannel is the channel that the receiver threads receive a file path to open for
   searching.
   @param targetname is the target substring to find.
 */
void receiver(channel<message> *printingChannel, channel<std::filesystem::path> *fileChannel,
              std::string targetName);

int main(int argc, char **argv) {
    std::string dir = "";

    if(argc < 2) {
        std::cout << "Usage: search <target_string> [directory]" << std::endl;
    }

    std::string targetWord = argv[1];
    if(argc == 3) {
        if(!std::filesystem::exists(argv[2])) {
            std::cout << "Directory does not exist. Exiting..." << std::endl;
            return -1;
        }
        dir = "./" + (std::string)argv[2];
    } else {
        dir = ".";
    }
    std::cout << "!---- Search Started ----!" << std::endl;
    std::cout << "Target Folder: " << dir << std::endl;
    std::cout << "Target Text: " << targetWord << std::endl;
    auto numThreads = std::thread::hardware_concurrency();

    if(numThreads < 2) {
        numThreads = 2;
    }
    std::cout << "Using a Pool of " << numThreads << " threads to search." << std::endl;

    // create buffer channel of strings that point to files or directories (directory entries)
    channel<std::filesystem::path> *fileChannel = makeChannel<std::filesystem::path>(10);

    // create channel for printing
    channel<message> *printingChannel = makeChannel<message>(10);

    // create the producer thread
    std::thread producerThread(producer, fileChannel, dir);

    // create the printer thread
    std::thread printerThread(printer, printingChannel);

    auto receiverThreads = std::vector<std::thread>();

    for(int i = 0; i < numThreads; i++) {
        receiverThreads.emplace_back(receiver, printingChannel, fileChannel, targetWord);
    }

    producerThread.join();

    for(int i = 0; i < numThreads; i++) {
        receiverThreads[i].join();
    }

    printingChannel->close();
    printerThread.join();
    std::cout << "!---- Search Complete ----!" << std::endl;

    delete fileChannel;
    delete printingChannel;

    return 0;
}

void printer(channel<message> *printingChannel) {
    while(!printingChannel->isClosed()) {
        message res;
        try {
            res = printingChannel->receive();
            std::cout << "----------" << std::endl;
            std::cout << "Thread " << res.threadId << " found a match." << std::endl;
            std::cout << "File: " << res.filePath << std::endl;
            std::cout << "Line " << res.matchedLineNumber << ": " << res.matchedLine << std::endl;
            std::cout << "----------" << std::endl;
        } catch(std::runtime_error e) {
            break;
        }
    }
    return;
}

void producer(channel<std::filesystem::path> *fileChannel, std::string startingDirectory) {
    for(const auto &entry : std::filesystem::recursive_directory_iterator(startingDirectory)) {
        std::filesystem::path path = entry.path();
        if(path.extension().string() == ".cc" || path.extension().string() == ".c" ||
           path.extension().string() == ".cpp" || path.extension().string() == ".h" ||
           path.extension().string() == ".hpp" || path.extension().string() == ".sh" ||
           path.extension().string() == ".py" || path.extension().string() == ".txt") {
            fileChannel->send(path);
        }
    }
    fileChannel->close();
    return;
}

void receiver(channel<message> *printingChannel, channel<std::filesystem::path> *fileChannel,
              std::string targetWord) {
    while(!fileChannel->isClosed()) {
        std::filesystem::path filepath;
        try {
            filepath = fileChannel->receive();
            // open file
            std::ifstream fileStream;
            fileStream.open(filepath.c_str());
            if(!fileStream.is_open()) {
                continue;
            }

            std::string currLine;
            int currLineIdx = 0;
            while(std::getline(fileStream, currLine)) {
                currLineIdx++;
                if(currLine.find(targetWord) != std::string::npos) {
                    message res;
                    res.filePath = filepath;
                    res.threadId = std::this_thread::get_id();
                    res.matchedLineNumber = currLineIdx;
                    res.matchedLine = currLine;
                    printingChannel->send(res);
                }
            }
        } catch(std::runtime_error e) {
            break;
        }
    }
    return;
}
