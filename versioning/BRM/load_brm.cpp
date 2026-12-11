/* Copyright (C) 2014 InfiniDB, Inc.

   This program is free software; you can redistribute it and/or
   modify it under the terms of the GNU General Public License
   as published by the Free Software Foundation; version 2 of
   the License.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston,
   MA 02110-1301, USA. */

/*****************************************************************************
 * $Id: load_brm.cpp 1905 2013-06-14 18:42:28Z rdempsey $
 *
 ****************************************************************************/

#include <unistd.h>
#include <iostream>
#include <string>
#include <stdexcept>
using namespace std;

#include <boost/interprocess/shared_memory_object.hpp>
#include <boost/interprocess/mapped_region.hpp>
#include <boost/interprocess/sync/interprocess_mutex.hpp>
namespace bi = boost::interprocess;

#include "IDBPolicy.h"
#include "blockresolutionmanager.h"
#include "shmkeys.h"
#include "processuser.h"

#include <boost/program_options.hpp>
namespace po = boost::program_options;
using namespace BRM;

namespace
{
struct CtlShmImage
{
  bi::interprocess_mutex controlFifoMutex;
};

}  // namespace

int main(int argc, char** argv)
{
  string prefix;

  po::options_description desc("usage: load_brm [options] prefix\n\nOptions");
  desc.add_options()("help,h", "Display this help.")("fix-free-list,f", "Possibly fix a corrupted Free List.");
  utils::addNoCheckUserOption(desc);

  po::options_description hidden;
  hidden.add_options()("prefix", po::value<string>(&prefix));
  po::options_description all;
  all.add(desc).add(hidden);

  po::positional_options_description pos;
  pos.add("prefix", 1);

  po::variables_map vm;

  try
  {
    po::store(po::command_line_parser(argc, argv).options(all).positional(pos).run(), vm);
    po::notify(vm);
  }
  catch (po::error& e)
  {
    cerr << "load_brm: " << e.what() << endl << desc << endl;
    return 1;
  }

  if (vm.count("help"))
  {
    cout << desc << endl;
    return 0;
  }

  utils::requireDefaultUser(vm.count("no-check-user"), argv[0]);

  if (prefix.empty())
  {
    cerr << desc << endl;
    return 1;
  }

  const bool fflg = vm.count("fix-free-list");

  idbdatafile::IDBPolicy::configIDBPolicy();

  BlockResolutionManager brm;
  int err;
  err = brm.loadState(prefix, fflg);

  if (err != 0)
  {
    cout << "Loading BRM snapshot failed (" << prefix << ")\n";
    return 1;
  }

  err = brm.replayJournal(prefix);

  if (err < 0)
  {
    cout << "Could not load BRM journal file\n";
    return 1;
  }

  ShmKeys shmkeys;
  string key_name = ShmKeys::keyToName(shmkeys.DECOMSVRMUTEX_SYSVKEY);
  bi::shared_memory_object::remove(key_name.c_str());
  bi::permissions perms;
  perms.set_unrestricted();

  try
  {
    bi::shared_memory_object shm(bi::create_only, key_name.c_str(), bi::read_write, perms);
    shm.truncate(sizeof(CtlShmImage));
    bi::mapped_region region(shm, bi::read_write);
    (void)new (region.get_address()) CtlShmImage;
  }
  catch (...)
  {
    // Hmm...we just deleted it above, but the create failed...just bail out
    throw runtime_error("couldn't create DecomSvr shm");
  }

  /* An OAM friendly success msg */
  cout << "OK.\n";
  cout << "Successfully loaded BRM snapshot\n";
  cout << "Successfully replayed " << err << " BRM transactions\n";

  return 0;
}
