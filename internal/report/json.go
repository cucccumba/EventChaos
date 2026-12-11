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
	file, err := CreateFile(path)
	if err != nil {
		return err
	}

	return WriteReservedFile(file, report)
}

func CreateFile(path string) (*os.File, error) {
	file, err := os.OpenFile(
		path,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0600,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"create execution report: %w",
			err,
		)
	}

	return file, nil
}

// WriteReservedFile writes the report and closes the file created by CreateFile.
func WriteReservedFile(file *os.File, report ExecutionReport) (err error) {
	defer func() {
		closeErr := file.Close()

		if err == nil && closeErr != nil {
			err = fmt.Errorf(
				"close execution report: %w",
				closeErr,
			)
		}

		if err != nil {
			_ = os.Remove(file.Name())
		}
	}()

	return WriteJSON(file, report)
}
