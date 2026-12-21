package commands

import (
	"encoding/json"
	"fmt"

	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

func tunnelJSONError(err error) {
	data, _ := json.Marshal(map[string]interface{}{"ok": false, "error": err.Error()})
	fmt.Println(string(data))
	base.SetExitStatus(1)
}

func tunnelJSONPrint(value interface{}) {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		tunnelJSONError(err)
		return
	}
	fmt.Println(string(data))
}
