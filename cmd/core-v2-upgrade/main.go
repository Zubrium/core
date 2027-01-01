// Command core-v2-upgrade performs an explicitly confirmed offline upgrade.
package main

import "github.com/Zubrium/core/v3/presentation/lib/handlers/offlineobjects"

func main() { offlineobjects.RunUpgrade() }
