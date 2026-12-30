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

/*******************************************************************************
 * $Id: dbbuilder.cpp 2101 2013-01-21 14:12:52Z rdempsey $
 *
 *******************************************************************************/

#include <stdio.h>
#include <unistd.h>
#include <cerrno>
#include <stdexcept>
using namespace std;

#include "basic/string_utils.h"
#include <boost/algorithm/string.hpp>

#include "mcsconfig.h"
#include "dbbuilder.h"
#include "systemcatalog.h"
#include "liboamcpp.h"
#include "configcpp.h"
#include "IDBPolicy.h"

using namespace oam;
using namespace dmlpackageprocessor;
using namespace dmlpackage;
using namespace idbdatafile;

#include "objectidmanager.h"
using namespace execplan;

#include "installdir.h"

string tmpDir;
string logFile;

enum BUILD_OPTION
{
  SYSCATALOG_ONLY = 7,  // Create systables only
};

namespace
{
int setUp()
{
  string cmd = "/bin/rm -f " + logFile + " >/dev/null 2>&1";
  int rc = system(cmd.c_str());
  cmd = "/bin/touch -f " + logFile + " >/dev/null 2>&1";
  rc = system(cmd.c_str());
  return rc;
}

int checkNotThere(WriteEngine::FID fid)
{
  WriteEngine::FileOp fileOp;

  return (fileOp.existsDefaultFile(fid) ? -1 : 0);
}

void usage()
{
  cerr << "Usage: dbbuilder [-h] function" << endl
       << "  -h Display this help info" << endl
       << " function" << endl
       << "  7  Build system tables only" << endl
       << endl
       << "WARNING! Using this tool improperly can render your database unusable!" << endl;
}

const unsigned sysCatalogErr = logging::M0060;

void messageHandler(const string& src, const string& msg, bool isCritErr = true)
{
  logging::LoggingID lid(19);
  logging::MessageLog ml(lid);
  logging::Message::Args args;
  logging::Message message(sysCatalogErr);

  if (isCritErr)
  {
    args.add(string("error"));
    args.add(msg);
    message.format(args);
    ml.logCriticalMessage(message);
    cout << src << " was not successful. " << msg << endl;
  }
  else
  {
    args.add(string("status"));
    args.add(msg);
    message.format(args);
    ml.logInfoMessage(message);

    if (src.empty())
      cout << msg << endl;
    else
      cout << src << " was not completed. " << msg << endl;
  }
}

}  // namespace

int main(int argc, char* argv[])
{
  int buildOption;
  int c;
  Oam oam;
  int rc = 0;

  opterr = 0;

  while ((c = getopt(argc, argv, "h")) != EOF)
    switch (c)
    {
      case 'h':
      case '?':
      default:
        usage();
        return (c == 'h' ? 0 : 1);
        break;
    }

  if ((argc - optind) < 1)
  {
    usage();
    return 1;
  }

  logFile = string(MCSLOGDIR) + "/install/dbbuilder.status";

  buildOption = atoi(argv[optind++]);

  if (buildOption != SYSCATALOG_ONLY)
  {
    usage();
    return 1;
  }

  if (setUp())
  {
    cerr << "setUp() call error " << endl;
  }

  bool canWrite = true;

  if (access(logFile.c_str(), W_OK) != 0)
    canWrite = false;

  // MCOL-5162 Automatic syscat upgrade
  // The below std::unordered_map's are used by the
  // SystemCatalog::upgrade() call.
  bool isUpgrade = false;
  bool hasErrors = false;

  std::unordered_map<int, std::pair<int, bool>> upgradeOidMap;
  upgradeOidMap[OID_SYSTABLE_AUXCOLUMNOID] =         // This is the candidate OID for the upgrade.
      std::make_pair(OID_SYSTABLE_OBJECTID, false);  // std::pair::first is the reference OID used
                                                     // to fill the candidate OID with default vals
                                                     // std::pair::second is set to false by default
                                                     // which means the candidate OID will not be
                                                     // upgraded. This is set to true in the code
                                                     // below if a specific condition is met. Please
                                                     // note that the candidate and reference OID
                                                     // datatypes and colwidths are assumed to be the
                                                     // same in SystemCatalog::upgrade().
  upgradeOidMap[OID_SYSCOLUMN_CHARSETNUM] = std::make_pair(OID_SYSCOLUMN_OBJECTID, false);

  std::unordered_map<int, OidTypeT> upgradeOidTypeMap;
  upgradeOidTypeMap[OID_SYSTABLE_AUXCOLUMNOID] = std::make_pair(CalpontSystemCatalog::INT, 4);
  upgradeOidTypeMap[OID_SYSCOLUMN_CHARSETNUM] = std::make_pair(CalpontSystemCatalog::INT, 4);

  std::unordered_map<int, std::string> upgradeOidDefaultValStrMap;
  upgradeOidDefaultValStrMap[OID_SYSTABLE_AUXCOLUMNOID] = "0";
  upgradeOidDefaultValStrMap[OID_SYSCOLUMN_CHARSETNUM] = "0";

  try
  {
    if (checkNotThere(1001) != 0)
    {
      for (auto iter = upgradeOidMap.begin(); iter != upgradeOidMap.end(); iter++)
      {
        std::string detail;

        switch (SystemCatalog::checkUpgradeCandidate(iter->first, (iter->second).first, detail))
        {
          case SystemCatalog::UpgradeState::Needed:
          case SystemCatalog::UpgradeState::Leftover:
            (iter->second).second = true;
            isUpgrade = true;
            break;

          case SystemCatalog::UpgradeState::Done: break;

          case SystemCatalog::UpgradeState::Inconsistent:
          case SystemCatalog::UpgradeState::Error:
            // Leave it alone: it may hold catalog data written after an earlier
            // upgrade, so it might need manual intervention to fix properly
            hasErrors = true;
            messageHandler("Upgrade system catalog", detail + ". The column is left as it is.", true);
            break;
        }

        messageHandler("",
                       std::string("Upgrade flag is ") + std::to_string(isUpgrade) +
                           std::string(" after checking upgrade candidate ") + detail,
                       false);
      }

      if (hasErrors)
      {
        string cmd =
            "echo 'FAILED: inconsistent system catalog columns, see the critical log' > " + logFile;

        if (canWrite)
          rc = system(cmd.c_str());
        else
          cerr << cmd << endl;

        return 1;
      }

      if (!isUpgrade)
      {
        string cmd = "echo 'OK: buildOption=" + oam.itoa(buildOption) + "' > " + logFile;

        if (canWrite)
        {
          rc = system(cmd.c_str());
        }
        else
        {
          cerr << cmd << endl;
        }

        messageHandler("Build system catalog",
                       "System catalog appears to exist.  It will remain intact "
                       "for reuse.  The database is not recreated.",
                       false);
        return 1;
      }
    }

    //@bug5554, make sure IDBPolicy matches the Columnstore.xml config
    try
    {
      string calpontConfigFile(std::string(MCSSYSCONFDIR) + "/columnstore/Columnstore.xml");
      config::Config* sysConfig = config::Config::makeConfig(calpontConfigFile.c_str());
      string tmp = sysConfig->getConfig("Installation", "DBRootStorageType");

      if (datatypes::ASCIIStringCaseInsensetiveEquals(tmp, "hdfs"))
      {
        // HDFS is configured
        if (!IDBPolicy::useHdfs())  // error install plugin
          throw runtime_error("HDFS is not enabled, installPlugin may have failed.");

        else if (!IDBFileSystem::getFs(IDBDataFile::HDFS).filesystemIsUp())
          throw runtime_error("HDFS FS is NULL, check env variables.");
      }
    }
    catch (const exception& ex)
    {
      string cmd(string("echo 'FAILED: ") + ex.what() + "' > " + logFile);

      if (canWrite)
        rc = system(cmd.c_str());
      else
        cerr << cmd << endl;

      messageHandler("Build system catalog", ex.what(), false);
      return 1;
    }
    catch (...)
    {
      string cmd = "echo 'FAILED:  HDFS checking.' > " + logFile;

      if (canWrite)
        rc = system(cmd.c_str());
      else
        cerr << cmd << endl;

      messageHandler("Build system catalog", "HDFS check failed.", false);
      return 1;
    }

    // create an initial oid bitmap file
    {
      ObjectIDManager oidm;
    }

    SystemCatalog sysCatalog;

    if (!isUpgrade)
    {
      sysCatalog.build();
    }
    else
    {
      string cmd = "echo 'Upgrade system catalog' > " + logFile;
      if (canWrite)
      {
        rc = system(cmd.c_str());
      }
      else
      {
        cerr << cmd << endl;
      }
      sysCatalog.upgrade(upgradeOidMap, upgradeOidTypeMap, upgradeOidDefaultValStrMap);
    }

    std::string cmd = "echo 'OK: buildOption=" + oam.itoa(buildOption) + "' > " + logFile;

    if (canWrite)
      rc = system(cmd.c_str());
    else
      cerr << cmd << endl;

    // dbbuilder runs as whoever started it (root in a container); its BRM
    // segments already belong to that user, so don't let save_brm refuse.
    cmd = "save_brm --no-check-user";

    if (canWrite)
    {
      rc = system(cmd.c_str());

      if (rc != 0)
      {
        ostringstream os;
        os << "Warning: running " << cmd << " failed.  This is usually non-fatal.";
        cerr << os.str() << endl;
        messageHandler("Save BRM", os.str());
      }
    }
    else
      cerr << cmd << endl;

    if (hasErrors)
    {
      cmd = "echo 'FAILED: inconsistent system catalog columns, see the critical log' > " + logFile;

      if (canWrite)
        rc = system(cmd.c_str());
      else
        cerr << cmd << endl;

      return 1;
    }

    return 0;
  }
  catch (exception& ex)
  {
    string cmd = "echo 'FAILED: buildOption=" + oam.itoa(buildOption) + "' > " + logFile;

    if (canWrite)
      rc = system(cmd.c_str());
    else
      cerr << cmd << endl;

    messageHandler("Build system catalog", ex.what());
  }
  catch (...)
  {
    string cmd = "echo 'FAILED: buildOption=" + oam.itoa(buildOption) + "' > " + logFile;

    if (canWrite)
      rc = system(cmd.c_str());
    else
      cerr << cmd << endl;

    string err("Caught unknown exception!");
    messageHandler("Build system catalog", err);
  }

  return 1;
}
