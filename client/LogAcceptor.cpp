// Copyright (c) 2015-2019 Josh Blum
// SPDX-License-Identifier: BSL-1.0

#include "LogAcceptor.hpp"
#include "SoapyRemoteDefs.hpp"
#include "SoapyRPCSocket.hpp"
#include "SoapyRPCPacker.hpp"
#include "SoapyRPCUnpacker.hpp"
#include <SoapySDR/Logger.hpp>
#include <algorithm>
#include <ciso646>
#include <csignal> //sig_atomic_t
#include <cassert>
#include <mutex>
#include <thread>
#include <map>

//timeout for the log polling loop before rechecking status
#define LOG_POLL_TIMEOUT_US 1500000

//minimum per-attempt timeout and retry count for logger connection setup,
//since the caller just connected the primary RPC socket
#define LOG_CONNECT_MIN_TIMEOUT_US 500000
#define LOG_CONNECT_MAX_ATTEMPTS 3

/***********************************************************************
 * Log acceptor thread implementation
 **********************************************************************/
struct LogAcceptorThreadData
{
    LogAcceptorThreadData(void):
        timeoutUs(SOAPY_REMOTE_SOCKET_TIMEOUT_US),
        done(true),
        thread(nullptr),
        useCount(0)
    {
        return;
    }

    ~LogAcceptorThreadData(void)
    {
        if (thread != nullptr) this->shutdown();
    }

    void activate(void);

    void shutdown(void);

    void handlerLoop(void);

    SoapyRPCSocket client;
    std::string url;
    long timeoutUs;
    sig_atomic_t done;
    std::thread *thread;
    sig_atomic_t useCount;
};

void LogAcceptorThreadData::activate(void)
{
    //clean up any previous completed worker thread before re-activating
    if (thread != nullptr)
    {
        thread->join();
        delete thread;
        thread = nullptr;
    }
    client.close();

    const long connectTimeoutUs = std::max<long>(timeoutUs, LOG_CONNECT_MIN_TIMEOUT_US);
    std::string connectErr;
    std::string activateErr;

    //retry connecting and starting log forwarding in case the server
    //listener or link is briefly delayed after primary socket setup
    for (int attempt = 0; attempt < LOG_CONNECT_MAX_ATTEMPTS; attempt++)
    {
        client.close();
        int ret = client.connect(url, connectTimeoutUs);
        if (ret != 0)
        {
            connectErr = client.lastErrorMsg();
            continue;
        }
        connectErr.clear();

        try
        {
            //startup forwarding
            SoapyRPCPacker packerStart(client);
            packerStart & SOAPY_REMOTE_START_LOG_FORWARDING;
            packerStart();
            SoapyRPCUnpacker unpackerStart(client, true, connectTimeoutUs);
            done = false;
            thread = new std::thread(&LogAcceptorThreadData::handlerLoop, this);
            return;
        }
        catch (const std::exception &ex)
        {
            activateErr = ex.what();
            client.close();
        }
    }

    if (not connectErr.empty())
    {
        SoapySDR::logf(SOAPY_SDR_ERROR, "SoapyLogAcceptor::connect(%s) FAIL: %s", url.c_str(), connectErr.c_str());
    }
    else
    {
        SoapySDR::logf(SOAPY_SDR_ERROR, "SoapyLogAcceptor::activate(%s) FAIL: %s", url.c_str(), activateErr.c_str());
    }
    done = true;
}

void LogAcceptorThreadData::shutdown(void)
{
    try
    {
        //shutdown forwarding (ignore reply)
        SoapyRPCPacker packerStop(client);
        packerStop & SOAPY_REMOTE_STOP_LOG_FORWARDING;
        packerStop();

        //graceful disconnect (ignore reply)
        SoapyRPCPacker packerHangup(client);
        packerHangup & SOAPY_REMOTE_HANGUP;
        packerHangup();
    }
    catch (const std::exception &ex)
    {
        SoapySDR::logf(SOAPY_SDR_ERROR, "SoapyLogAcceptor::shutdown(%s) FAIL: %s", url.c_str(), ex.what());
    }

    //the thread will exit due to the requests above
    assert(thread != nullptr);
    done = true;
    thread->join();
    delete thread;
    thread = nullptr;
    client.close();
}

void LogAcceptorThreadData::handlerLoop(void)
{
    try
    {
        //loop while active to relay messages to logger
        while (not done)
        {
            if (not client.selectRecv(LOG_POLL_TIMEOUT_US)) continue;
            SoapyRPCUnpacker unpackerLogMsg(client, true, -1/*no timeout*/);
            if (unpackerLogMsg.done()) break; //got stop reply
            char logLevel = 0;
            std::string message;
            unpackerLogMsg & logLevel;
            unpackerLogMsg & message;
            SoapySDR::log(SoapySDR::LogLevel(logLevel), message);
        }
    }
    catch (const std::exception &ex)
    {
        SoapySDR::logf(SOAPY_SDR_ERROR, "SoapyLogAcceptor::handlerLoop(%s) FAIL: %s", url.c_str(), ex.what());
    }

    done = true;
}

/***********************************************************************
 * log acceptor threads and subscription tracking
 **********************************************************************/
static std::mutex logMutex;

//unique server id to thread data
static std::map<std::string, LogAcceptorThreadData> handlers;

//cleanup completed and restart on errors
static void threadMaintenance(void)
{
    auto it = handlers.begin();
    while (it != handlers.end())
    {
        auto &data = it->second;

        //no subscribers, erase
        if (data.useCount == 0)
        {
            handlers.erase(it++);
            continue;
        }

        //first time, or error occurred
        if (data.done) data.activate();

        //next element
        ++it;
    }
}

/***********************************************************************
 * client subscription hooks
 **********************************************************************/
SoapyLogAcceptor::SoapyLogAcceptor(const std::string &url, SoapyRPCSocket &sock, const long timeoutUs)
{
    const long rpcTimeoutUs = (timeoutUs != 0)
        ? std::max<long>(timeoutUs, LOG_CONNECT_MIN_TIMEOUT_US)
        : 30000000;
    SoapyRPCPacker packer(sock);
    packer & SOAPY_REMOTE_GET_SERVER_ID;
    packer();
    SoapyRPCUnpacker unpacker(sock, true, rpcTimeoutUs);
    unpacker & _serverId;

    std::lock_guard<std::mutex> lock(logMutex);

    auto &data = handlers[_serverId];
    data.useCount++;
    data.url = url;
    if (timeoutUs != 0) data.timeoutUs = timeoutUs;

    threadMaintenance();
}

SoapyLogAcceptor::~SoapyLogAcceptor(void)
{
    std::lock_guard<std::mutex> lock(logMutex);

    auto &data = handlers.at(_serverId);
    data.useCount--;

    threadMaintenance();
}
