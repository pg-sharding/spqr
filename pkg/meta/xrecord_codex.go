package meta

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
)

type xrecordInterfaceArg struct {
	Type  string          `json:"type,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
}

var xrecordScalarTypes = []reflect.Type{
	reflect.TypeOf(false),
	reflect.TypeOf(int(0)), reflect.TypeOf(int8(0)), reflect.TypeOf(int16(0)), reflect.TypeOf(int32(0)), reflect.TypeOf(int64(0)),
	reflect.TypeOf(uint(0)), reflect.TypeOf(uint8(0)), reflect.TypeOf(uint16(0)), reflect.TypeOf(uint32(0)), reflect.TypeOf(uint64(0)),
	reflect.TypeOf(float32(0)), reflect.TypeOf(float64(0)), reflect.TypeOf(""),
}

func marshalXRecordArg(value any) ([]byte, error) {
	valueJSON, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	values := xrecordInterfaceValues(reflect.ValueOf(value))
	interfaces := make([]xrecordInterfaceArg, 0, len(values))
	for _, value := range values {
		if value.IsNil() {
			interfaces = append(interfaces, xrecordInterfaceArg{})
			continue
		}
		concrete := value.Elem()
		raw, err := json.Marshal(concrete.Interface())
		if err != nil {
			return nil, err
		}
		interfaces = append(interfaces, xrecordInterfaceArg{Type: concrete.Type().String(), Value: raw})
	}
	return json.Marshal(struct {
		Value      json.RawMessage       `json:"$spqr_value"`
		Interfaces []xrecordInterfaceArg `json:"$spqr_interfaces"`
	}{Value: valueJSON, Interfaces: interfaces})
}

func unmarshalXRecordArg(raw []byte, target reflect.Value) error {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return err
	}
	_, ok := envelope["$spqr_value"]
	if !ok {
		return json.Unmarshal(raw, target.Addr().Interface())
	}
	var arg struct {
		Value      json.RawMessage       `json:"$spqr_value"`
		Interfaces []xrecordInterfaceArg `json:"$spqr_interfaces"`
	}
	if err := json.Unmarshal(raw, &arg); err != nil {
		return err
	}
	if err := json.Unmarshal(arg.Value, target.Addr().Interface()); err != nil {
		return err
	}
	values := xrecordInterfaceValues(target)
	if len(values) != len(arg.Interfaces) {
		return fmt.Errorf("XRecord interface metadata count mismatch: got %d, expected %d", len(arg.Interfaces), len(values))
	}
	for index, value := range values {
		entry := arg.Interfaces[index]
		if entry.Type == "" {
			value.SetZero()
			continue
		}
		var concreteType reflect.Type
		for _, scalarType := range xrecordScalarTypes {
			if scalarType.String() == entry.Type {
				concreteType = scalarType
				break
			}
		}
		if concreteType == nil {
			return fmt.Errorf("unsupported XRecord interface type %q", entry.Type)
		}
		concrete := reflect.New(concreteType)
		if err := json.Unmarshal(entry.Value, concrete.Interface()); err != nil {
			return err
		}
		value.Set(concrete.Elem())
	}
	return nil
}

func xrecordInterfaceValues(value reflect.Value) []reflect.Value {
	if !value.IsValid() {
		return nil
	}
	for value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return nil
		}
		value = value.Elem()
	}
	var values []reflect.Value
	switch value.Kind() {
	case reflect.Interface:
		values = append(values, value)
	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			field := value.Type().Field(i)
			if field.PkgPath != "" || strings.Split(field.Tag.Get("json"), ",")[0] == "-" {
				continue
			}
			fieldValue := value.Field(i)
			if fieldValue.Kind() == reflect.Interface {
				values = append(values, fieldValue)
			} else if fieldValue.Kind() == reflect.Slice && fieldValue.Type().Elem().Kind() == reflect.Interface {
				for j := 0; j < fieldValue.Len(); j++ {
					values = append(values, fieldValue.Index(j))
				}
			}
		}
	case reflect.Slice, reflect.Array:
		if value.Type().Elem().Kind() == reflect.Interface {
			for i := 0; i < value.Len(); i++ {
				values = append(values, value.Index(i))
			}
		}
	}
	return values
}
