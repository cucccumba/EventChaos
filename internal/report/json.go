package report

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
)

func WriteJSON(
	writer io.Writer,
	report ExecutionReport,
) error {
	encoder := json.NewEncoder(writer)

	encoder.SetIndent("", "  ")
	encoder.SetEscapeHTML(false)

	if err := encoder.Encode(report); err != nil {
		return fmt.Errorf(
			"encode execution report: %w",
			err,
		)
	}

	return nil
}

func WriteJSONFile(
	path string,
	report ExecutionReport,
) (err error) {
	file, err := os.OpenFile(
		path,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0600,
	)
	if err != nil {
		return fmt.Errorf(
			"create execution report: %w",
			err,
		)
	}

	defer func() {
		closeErr := file.Close()

		if err == nil && closeErr != nil {
			err = fmt.Errorf(
				"close execution report: %w",
				closeErr,
			)
		}

		if err != nil {
			_ = os.Remove(path)
		}
	}()

	return WriteJSON(file, report)
}
