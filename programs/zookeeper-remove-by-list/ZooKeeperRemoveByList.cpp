#include <list>
#include <iostream>
#include <Common/EventNotifier.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <boost/program_options.hpp>


int mainEntryClickHouseZooKeeperRemoveByList(int argc, char ** argv);
int mainEntryClickHouseZooKeeperRemoveByList(int argc, char ** argv)
try
{
    boost::program_options::options_description desc("Allowed options");
    desc.add_options()
        ("help,h", "produce help message")
        ("address,a", boost::program_options::value<std::string>()->required(),
        "addresses of ZooKeeper instances, comma separated. Example: example01e.clickhouse.com:2181")
        ;

    boost::program_options::variables_map options;
    boost::program_options::store(boost::program_options::parse_command_line(argc, argv, desc), options);

    if (options.contains("help"))
    {
        std::cout << "Remove nodes in ZooKeeper by list passed in stdin." << std::endl;
        std::cout << "Usage: " << argv[0] << " [options] < list_of_nodes_on_each_line" << std::endl;
        std::cout << desc << std::endl;
        return 1;
    }

    DB::EventNotifier::init();
    auto zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(options.at("address").as<std::string>());

    DB::ReadBufferFromFileDescriptor in(STDIN_FILENO);
    std::list<std::future<Coordination::RemoveResponse>> futures;

    std::cerr << "Requested: ";
    while (!in.eof())
    {
        std::string path;
        DB::readEscapedString(path, in);
        DB::assertString("\n", in);
        futures.emplace_back(zookeeper->asyncRemove(path));
        std::cerr << ".";
    }
    std::cerr << "\n";

    std::cerr << "Done: ";
    for (auto & future : futures)
    {
        try
        {
            (void)future.get();
        }
        catch (...)
        {
            std::cerr << DB::getCurrentExceptionMessage(true) << '\n';
        }
        std::cerr << ".";
    }
    std::cerr << "\n";

    return 0;
}
catch (...)
{
    std::cerr << DB::getCurrentExceptionMessage(true) << '\n';
    throw;
}
